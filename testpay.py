#!/usr/bin/env python3
import json
import re
import subprocess
import time

from fakeinvoice import testinvoice
from enum import Enum

from pathlib import Path
import grpc
from pyln.grpc import node_pb2_grpc, node_pb2, Amount
from google.protobuf.json_format import MessageToDict
import glclient


stub = None
signer = None
scheduler = None
node = None


def init_grpc_node():
    """Initialize connection to a local node via grpc"""

    GRPC_PORT = 9736

    p = Path.home() / ".lightning/bitcoin"
    cert_path = p / "client.pem"
    key_path = p / "client-key.pem"
    ca_cert_path = p / "ca.pem"

    creds = grpc.ssl_channel_credentials(
            root_certificates=ca_cert_path.open('rb').read(),
            private_key=key_path.open('rb').read(),
            certificate_chain=cert_path.open('rb').read()
            )

    channel = grpc.secure_channel(
            f"localhost:{GRPC_PORT}",
            creds,
            options=(('grpc.ssl_target_name_override', 'cln'),)
            )
    global stub
    stub = node_pb2_grpc.NodeStub(channel)


def init_gl_node():
    seed_loc = "/home/alex/coding/glnode/seed2"
    device_creds_loc = "/home/alex/coding/glnode/device_creds2"

    with open(seed_loc, "rb") as f:
        seed = f.read()
        print(f"have seed: {bytes.hex(seed)}")

    print(bytes.hex(seed))

    with open(device_creds_loc, "rb") as f:
        device_creds = glclient.Credentials.from_bytes(f.read())
        print("have device credentials")

    global signer
    global scheduler
    global node
    signer = glclient.Signer(seed, "bitcoin", device_creds)
    scheduler = glclient.Scheduler("bitcoin", device_creds)
    node = scheduler.node()

    return (signer, scheduler, node)


def test_info(pay_plugin: str, size_msat: int, mode: str):
    if mode == 'grpc':
        info = stub.Getinfo(node_pb2.GetinfoRequest())
    elif mode == 'glclient':
        info = node.get_info()
    return(f"Running payment test {size_msat:,}msat with {pay_plugin} - "
           f"via {info.id.hex()} ({info.alias})")


class Result(Enum):
    """Payment attempt results are interpreted as these probe results based on
    the specific failure response."""
    NOTATTEMPTED = 1
    UNKNOWN = 2
    FAILED = 3
    PARTIAL = 4
    SUCCESS = 5


class PayResult:
    """The interpreted probe result status along with the plugin's response."""
    def __init__(self, result, rpc_response, code, amount_msat, invoice=None):
        self.result = result
        self.rpc_response = rpc_response
        self.code = code
        self.paid_msat = amount_msat
        self.invoice = invoice
        self.amount_msat = None
        self.htlc_amount_msat = None
        self.htlc_total_msat = None
        self.attempts = None

    def __repr__(self):
        return f'<self.result, self.paid_msat, self.invoice>'


def available_htlc_slots(mode='grpc'):
    """minimum htlc slots available when using any channel"""

    if mode == 'grpc':
        listpeerchannels = stub.ListPeerChannels(node_pb2.ListpeerchannelsRequest())
    elif mode == 'glclient':
        listpeerchannels = node.list_peer_channels()
        print('fixme: figure out how to list active htlcs')
        return 8
    channels = MessageToDict(listpeerchannels)['channels']
    max_htlcs = 483
    for channel in channels:
        channel_max = channel['maxAcceptedHtlcs']
        # My node is set to 8, but we can't see the remote side.
        channel_max = 8
        if 'htlcs' not in channel:
            max_htlcs = min(max_htlcs, channel_max)
            continue
        channel_htlc_count = len(channel['htlcs'])
        available = channel_max - channel_htlc_count
        max_htlcs = min(max_htlcs, available)
    return max_htlcs


def pending_payments(invoice: str=None):
    """HTLCs still in flight from ongoing payment attempts. Optionally filter
    by a specific invoice."""

    request = node_pb2.ListsendpaysRequest()
    request.status = node_pb2.ListsendpaysRequest.ListsendpaysStatus.PENDING
    listsendpays = stub.ListSendPays(request)
    pending = MessageToDict(listsendpays)
    if 'payments' in pending:
        filtered_by_invoice = []
        for payment in pending['payments']:
            if invoice:
                if invoice not in payment['bolt11']:
                    continue
            filtered_by_invoice.append(payment)
        return filtered_by_invoice
    return []


def wait_pending(timeout: int, invoice=None):
    """Wait up for htlcs from ongoing payment attempts to clear.  Optionally
    accept an invoice and wait for that pending payment specifically."""
    for _ in range(0, int(2 * timeout)):
        pending = pending_payments(invoice)
        if len(pending) < 1:
            break
        time.sleep(0.5)
        if _ == 239:
            raise Exception(f'Previous payment attempt has not cleared after 120s: {pending}')


def paystatus_data(invoice=None, label=None, mode='grpc'):
    """Fetch and filter listpays output by the payment invoice. Useful for pay
    plugin results."""
    if not invoice and not label:
        print("no invoice or label")
        return []
    # FIXME: Add label lookup
    if not invoice:
        print("no invoice")
        return []

    if mode == 'grpc':
        # FIXME: We really need paystatus here, but it's not available via grpc
        request = node_pb2.ListpaysRequest()
        request.bolt11 = invoice
        pay_status = stub.ListPays(request)
    if mode == 'glclient':
        # FIXME: query the specific invoice
        print("FIXME: Find where to get pay result in glclient.")
        return []

    print(invoice)
    # Each payment request is logged separately, with multiple attempts as a subset
    payments = MessageToDict(pay_status)['pays']
    print(payments[-1])

    if len(payments[-1]) < 1:
        print("no attempts in last payment")
        return []

    attempts = []
    # FIXME: We need access to listsendpays
    # If we made multiple requests, it's probably because the first one timed
    # out, so we probably only want to process the last one.
    for attempt in payments[-1]['pay'][-1]:
        if attempt['failure']['data']['failcodename'] == 'WIRE_INCORRECT_OR_UNKNOWN_PAYMENT_DETAILS' and attempt['failure']['data']['erring_node'] == '026a04ab98d9e4774ad806e302dddeb63bea16b5cb5f223ee77478e861bb583eb3':
            # Payment reached the target node
            attempts.append(attempt)
            print(attempt)
            # FIXME: adjust score properly here.
            pass

    return attempts


def listsendpays_data(invoice=None, label=None, mode='grpc'):
    """Fetch and filter listsendpays output by the payment invoice. Useful for
    xpay results."""
    if not invoice and not label:
        return []
    # FIXME: Add label lookup
    if not invoice:
        return []

    attempts = []

    if mode == 'grpc':
        listsendpays = stub.ListSendPays(node_pb2.ListsendpaysRequest())
    if mode == 'glclient':
        # FIXME: query the specific invoice
        listsendpays = node.list_send_pays()

    for pay in MessageToDict(listsendpays)['payments']:
        if 'bolt11' in pay and pay['bolt11'] == invoice:
            attempts.append(pay)
    return attempts


def process_xpay_result(err, amount, invoice: str) -> PayResult:
    """evaluate xpay output for payment test"""
    pattern = r"code: Some\((\d{3})\)"
    re_error_code = re.search(pattern, err.details())
    if re_error_code:
        code = int(re_error_code.group(1))
    else:
        raise Exception(f"Couldn't extract the xpay error from {err.details()}")
    if code == 203:
        # A CLN node running the paytest plugin will return 0x400F:
        # incorrect_or_unknown_payment_details once it agregates all parts
        return PayResult(Result.SUCCESS, err.details(), code, amount, invoice)

    if code == 205 and 'We could not find a usable set of paths' in err.details():
        print(err.details())
        return PayResult(Result.FAILED, err.details(), code, amount, invoice)

    if code == 209:
        if "(unknown_next_peer) for the invoice's route hint (1x1x1" in err.details():
            # This is the probe success case, but we still need to validate
            # the amount sent with a call to listsendpays before we can be sure
            # the full payment would have succeeded.
            return PayResult(Result.PARTIAL, err.details(), code, amount, invoice)

        # I think this generally means we were returned channel errors before
        # ever reaching our channel hint.  Generous debugging info here in case
        # this needs reevaluation.
        print("code 209, but didn't find unknown_next_peer")
        print(err.details())
        print(invoice)
        return PayResult(Result.FAILED, err.details(), code, amount, invoice)

    print(f'unhandled xpay result code: {code}')
    print(err.details())
    raise Exception('add handler for xpay {code}: {erro.details()}')


def askrene_running(mode='grpc') -> bool:
    """Askrene can become unresponsive.  Check that it's running before trying
    to use xpay."""
    if mode == 'glclient':
        # FIXME: implement
        return True
    request = node_pb2.GetroutesRequest()
    # FIXME: replace with our node info and run listpeerchannels to populate
    # any target peer node with a channel.
    request.source = bytes.fromhex('0350db628ae152a147996b59b06150593b7e6e596ebb5eddde95c4212dcb29185b')
    request.destination = bytes.fromhex('03925ecce6de3ebcd5dfcc42c0eefc697ca136724225d4c32ee01b133cb87696c7')
    request.amount_msat.msat = 1000
    request.layers.append('auto.localchans')
    request.maxfee_msat.msat = 50000
    request.final_cltv = 40
    try:
        stub.GetRoutes(request, timeout=15)
    except grpc._channel._InactiveRpcError as err:
        print(err)
        return False

    return True


def pay_with_xpay(node_id, amount=1000000, timeout=10, mode='grpc') -> PayResult:
    """Make a single xpay attempt via grpc and translate the error response to
    a probe result."""
    if mode =='glclient':
        print("Fixme: Can't pay with xpay via glclient")
        raise Exception('Xpay not supported with gl-client-py')
    invoice = testinvoice(node_id, amount)

    request = node_pb2.XpayRequest()
    request.invstring = invoice
    request.retry_for = timeout
    # Without a specialized paytest plugin on the receiving node, only a single
    # HTLC can be tested at a time.  Don't split the payment.
    request.layers.append('auto.no_mpp_support')
    request.maxfee.msat = min(int(amount * 0.02), 10000)
    if not askrene_running(mode):
        print('Askrene not responding. Restart plugin.')
        print('exiting')
        import sys
        sys.exit(1)
    try:
        # We should never success here
        result = stub.Xpay(request, timeout=int(timeout * 2 + 600))
        # result = stub.Xpay(request)
    except grpc._channel._InactiveRpcError as err:
        if err.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
            print("RPC timed out!")
            print(err)
            print(dir(err))
            print("Handling timeout")
            return PayResult(Result.FAILED, 'RPC deadline exceeded', 999, amount, invoice)

        # Normal probe result (xpay fails as expected.)
        return process_xpay_result(err, amount, invoice)

    raise Exception(f"this payment should not have succeeded: {result}")


def process_pay_result(err, amount, invoice, mode='grpc') -> PayResult:
    """Process a pay plugin attempt via grpc.  Translate the response to an
    appropriate probe result."""
    pattern = r"code: Some\((\d{3})\)"
    re_error_code = re.search(pattern, err.details())
    if re_error_code:
        code = int(re_error_code.group(1))
    else:
        raise Exception(f"Couldn't extract the xpay error from {err.details()}")
    print(code)
    # Greenlight specific
    if mode == 'glclient' and code == 205:
        if 'The source has disabled 1 of 1 channels, leaving capacity only 0msat' in err.details():
            # FIXME: This may not be success, but seems likely.  Need to confirm "source" == route hint node
            return PayResult(Result.SUCCESS, err.details(), code, amount, invoice)
    if code == 203:
        # A CLN node running the paytest plugin will return 0x400F:
        # incorrect_or_unknown_payment_details once it agregates all parts
        return PayResult(Result.SUCCESS, err.details(), code, amount, invoice)
    elif code == 204:
        if 'WIRE_UNKNOWN_NEXT_PEER' in err.details():
            return PayResult(Result.SUCCESS, err.details(), code, amount, invoice)
        print(err.details())
        raise Exception("Check this error - not sure if we reached the destination")
    elif code == 209:
        print(err.details())
        raise Exception("Check this error - not sure if we reached the destination")
    elif code == 210:
        if 'Ran out of routes to try' in err.details():
            return PayResult(Result.FAILED, err.details(), code, amount, invoice)
        print(err.details())
        print(listsendpays_data(invoice=invoice, mode=mode))
        raise Exception("Check this error. Validate with paystatus.")
    print(f'unhandled pay result code: {code}')
    print(err.details())
    print(listsendpays_data(invoice=invoice, mode=mode))
    return PayResult(Result.FAILED, "", code, amount, invoice)


def pay_with_pay(node_id, amount=1000000, timeout=10, mode='grpc') -> PayResult:
    invoice = testinvoice(node_id, amount)

    if mode == 'grpc':
        request = node_pb2.PayRequest()
        request.bolt11 = invoice
        request.retry_for = timeout
        request.maxfee.msat = min(int(amount * .02), 5000)
        try:
            stub.Pay(request)
        except grpc._channel._InactiveRpcError as err:
            return process_pay_result(err, amount, invoice, mode=mode)
    elif mode == 'glclient':
        # FIXME: add maxfee
        # FIXME: add try..except block
        try:
            request = node.pay(invoice)
        except ValueError as err:
            return process_pay_result(err, amount, invoice, mode=mode)

    raise Exception("this payment should not have succeeded.")


def make_a_payment(node_id,
                   amount=1000000,
                   plugin="pay",
                   timeout=10,
                   mode='grpc') -> PayResult:
    """Single payment attempt with pay or xpay"""
    if available_htlc_slots() < 3:
        print('too few htlc slots avialable')
        raise Exception('Too few outbound htlc slots available')

    invoice = testinvoice(node_id, amount)
    # Xpay only does one payment attempt at a time.
    if mode == 'xpay':
        wait_pending(300)
    else:
        wait_pending(120, invoice=invoice)

    # FIXME: add invoice
    if plugin not in ['pay', 'xpay']:
        raise Exception(f'{plugin} call support needs to be added')
    if plugin == 'pay':
        return pay_with_pay(node_id, amount, timeout, mode=mode)
    elif plugin == 'xpay':
        return pay_with_xpay(node_id, amount, timeout, mode=mode)
    raise Exception('select either `pay` or `xpay` for pay plugin')


def postprocess_pay_attempt(pay: PayResult, plugin='xpay', mode='grpc'):
    """By calling listsendpays (xpay) or paystatus (pay), we can better
    determine how successful the payment attempt was."""
    if plugin == 'xpay':
        pay.attempts = listsendpays_data(invoice=pay.invoice, mode=mode)
        # xpay doesn't provide a payment id or label to correlate the attempt
        # to the failure message, but it does stop as soon as we get an
        # unknown_next_peer failure (probe success case.) Just use the last
        # payment attempt for this invoice.
        # FIXME: Verify these come in ordered
        if len(pay.attempts) < 1:
            # print(pay)
            # print(pay.rpc_response)
            # raise Exception("No htlc created to attempt this payment")
            if pay.code == 205 and 'message' in pay.rpc_response:
                # Xpay gives up here with no usable paths to try.
                if 'We could not find a usable set of paths' in pay.rpc_response['message']:
                    pay.result = Result.FAILED
                    return pay
                # FIXME: test running out of paths with pay
            print("didn't try a payment?")
            pay.result = Result.FAILED

        if pay.result in [Result.SUCCESS, Result.PARTIAL]:
            # FIXME: For an mpp (versus a retry) we should check more than just the
            # last htlc.  Then we have to make sure each htlc reached the route
            # hint though.
            pay.htlc_amount_msat = int(pay.attempts[-1]['amountMsat']['msat'])
            pay.htlc_total_msat = int(pay.attempts[-1]['amountSentMsat']['msat'])
            if pay.htlc_amount_msat >= pay.amount_msat:
                pay.result = Result.SUCCESS
                pay.paid_msat = pay.htlc_amount_msat
        else:
            pass
            # FIXME: do I already populate the htlc_amount_msat field for a failure?
        # FIXME: extract details for pay plugin attempts also.

        return pay

    elif plugin == 'pay':
        pay.attempts = listsendpays_data(invoice=pay.invoice, mode=mode)
        # FIXME: Check all attempts
        if pay.result in [Result.SUCCESS, Result.PARTIAL]:
            pay.htlc_amount_msat = int(pay.attempts[-1]['amountMsat']['msat'])
            pay.htlc_total_msat = int(pay.attempts[-1]['amountSentMsat']['msat'])
            if pay.htlc_amount_msat >= pay.amount_msat:
                pay.result = Result.SUCCESS
                pay.paid_msat = pay.htlc_amount_msat
        return pay


def test_single_node_payment(node_id, amount=1000000,
                             plugin='pay', mode='grpc') -> PayResult:
    """Create an invoice to a fake node behind a target node and ask core
    lightning to attempt a payment to it."""

    # Allow time for pending htlcs to clear from previous attmepts
    if available_htlc_slots(mode=mode) < 3:
        for _ in range(180):
            if available_htlc_slots(mode=mode) > 3:
                break
            time.sleep(1)
        raise Exception('too few htlc slots avialable')

    if plugin == 'pay':
        timeout = 10
    else:
        timeout = 120
    if mode == 'grpc':
        request = node_pb2.ListnodesRequest()
        request.id=bytes.fromhex(node_id)
        nodes = stub.ListNodes(request).nodes
    elif mode == 'glclient':
        # FIXME: get listnodes rpc working over Greenlight
        # nodes = node.list_nodes(bytes.fromhex(node_id))
        request = node_pb2.ListnodesRequest()
        request.id=bytes.fromhex(node_id)
        nodes = stub.ListNodes(request).nodes

    if len(nodes) < 1:
        raise Exception(f"Could not find node {node_id} in gossip")
    alias = nodes[0].alias

    node_id_print = f'{node_id[0:10]}...'
    print(f'testing {node_id_print}: {alias}')

    start_time = time.time()
    pay = make_a_payment(node_id, amount, plugin=plugin, timeout=timeout, mode=mode)
    if pay.result == Result.FAILED and plugin == 'pay':
        # The initial attempt is quick to minimize wasted pay plugin retries
        # when the probe was in fact successful. If it actually fails, give it
        # more time. Xpay fails fast, so a retry is unneeded.
        print('first attempt failed, retrying with longer timeout.')
        start_time = time.time()
        pay = make_a_payment(node_id, amount, plugin=plugin, timeout=60)

    pay.amount_msat = amount

    if pay.code == 999:
        elapsed = time.time() - start_time
        print(f'{node_id_print} {pay.paid_msat}msat: {pay.result} '
              f' attempts=?, duration={elapsed:.3f}s, rpc timed out')
        return pay
    pay = postprocess_pay_attempt(pay, plugin=plugin, mode=mode)

    elapsed = time.time() - start_time

    if pay.result in [Result.PARTIAL, Result.SUCCESS]:
        print(f'{node_id_print} {pay.paid_msat}msat: {pay.result} '
              f'fee={pay.htlc_total_msat - pay.htlc_amount_msat} '
              f'({(pay.htlc_total_msat - pay.htlc_amount_msat) / pay.htlc_amount_msat:.4%})'
              f' attempts={len(pay.attempts)}, duration={elapsed:.3f}s')
    else:
        print(f'{node_id_print} {pay.paid_msat}msat: {pay.result} '
              f' attempts={len(pay.attempts)}, duration={elapsed:.3f}s')
    # There seems to be a minor race condition with xpay thinking the
    # previous payment attempt has not yet resolved.
    time.sleep(0.5)
    return pay


def run(mode='grpc'):
    """Execute payment attempts to a list of target nodes."""

    assert mode in ['grpc', 'glclient']
    payment_plugin = "xpay"
    if mode == 'glclient':
        init_gl_node()
        signer.run_in_thread()
    # FIXME: fully remove glclient mode dependency on this node
    init_grpc_node()
    # xpay will sometimes split payments as small as 1000sat.  Without a way to
    # ask to avoid mpp, we have to keep the payment small.
    size = 100000
    print(test_info(payment_plugin, size, mode=mode))
    print(f"started {time.asctime(time.localtime())}")
    start_time = time.time()
    score = []
    score.append(test_single_node_payment('03925ecce6de3ebcd5dfcc42c0eefc697ca136724225d4c32ee01b133cb87696c7', plugin=payment_plugin, amount=size, mode=mode))

    # Bitrefill Routing
    score.append(test_single_node_payment('030c3f19d742ca294a55c00376b3b355c3c90d61c6b6b39554dbc7ac19b141c14f', plugin=payment_plugin, amount=size, mode=mode))
    # tippin.me
    score.append(test_single_node_payment('03c2abfa93eacec04721c019644584424aab2ba4dff3ac9bdab4e9c97007491dda', plugin=payment_plugin, amount=size, mode=mode))
    # OpenNode.com
    score.append(test_single_node_payment('03abf6f44c355dec0d5aa155bdbdd6e0c8fefe318eff402de65c6eb2e1be55dc3e', plugin=payment_plugin, amount=size, mode=mode))
    # WalletOfSatoshi.com
    score.append(test_single_node_payment('035e4ff418fc8b5554c5d9eea66396c227bd429a3251c8cbc711002ba215bfc226', plugin=payment_plugin, amount=size, mode=mode))
    # Boltz
    score.append(test_single_node_payment('026165850492521f4ac8abd9bd8088123446d126f648ca35e60f88177dc149ceb2', plugin=payment_plugin, amount=size, mode=mode))
    # Boltz|CLN
    score.append(test_single_node_payment('02d96eadea3d780104449aca5c93461ce67c1564e2e1d73225fa67dd3b997a6018', plugin=payment_plugin, amount=size, mode=mode))
    # breez.diem.lsp
    score.append(test_single_node_payment('0264a62a4307d701c04a46994ce5f5323b1ca28c80c66b73c631dbcb0990d6e835', plugin=payment_plugin, amount=size, mode=mode))
    # ACINQ
    score.append(test_single_node_payment('03864ef025fde8fb587d989186ce6a4a186895ee44a926bfc370e2c366597a3f8f', plugin=payment_plugin, amount=size, mode=mode))
    # Binance
    score.append(test_single_node_payment('03a1f3afd646d77bdaf545cceaf079bab6057eae52c6319b63b5803d0989d6a72f', plugin=payment_plugin, amount=size, mode=mode))
    # bfx-lnd0
    score.append(test_single_node_payment('033d8656219478701227199cbd6f670335c8d408a92ae88b962c49d4dc0e83e025', plugin=payment_plugin, amount=size, mode=mode))
    # bfx-lnd1
    score.append(test_single_node_payment('03cde60a6323f7122d5178255766e38114b4722ede08f7c9e0c5df9b912cc201d6', plugin=payment_plugin, amount=size, mode=mode))
    # Kraken
    score.append(test_single_node_payment('02f1a8c87607f415c8f22c00593002775941dea48869ce23096af27b0cfdcc0b69', plugin=payment_plugin, amount=size, mode=mode))
    # Azteco
    score.append(test_single_node_payment('02abfbe63425b1ba4f245af72a0a85ba16cd13365704655b2abfc13e53ad338e02', plugin=payment_plugin, amount=size, mode=mode))
    # okx
    score.append(test_single_node_payment('0294ac3e099def03c12a37e30fe5364b1223fd60069869142ef96580c8439c2e0a', plugin=payment_plugin, amount=size, mode=mode))
    # block
    score.append(test_single_node_payment('027100442c3b79f606f80f322d98d499eefcb060599efc5d4ecb00209c2cb54190', plugin=payment_plugin, amount=size, mode=mode))
    # Strike
    score.append(test_single_node_payment('03c8e5f583585cac1de2b7503a6ccd3c12ba477cfd139cd4905be504c2f48e86bd', plugin=payment_plugin, amount=size, mode=mode))
    # River 1
    score.append(test_single_node_payment('03037dc08e9ac63b82581f79b662a4d0ceca8a8ca162b1af3551595b8f2d97b70a', plugin=payment_plugin, amount=size, mode=mode))
    # River 2
    score.append(test_single_node_payment('03aab7e9327716ee946b8fbfae039b0db85356549e72c5cca113ea67893d0821e5', plugin=payment_plugin, amount=size, mode=mode))
    # Blockstream Store
    score.append(test_single_node_payment('02df5ffe895c778e10f7742a6c5b8a0cefbe9465df58b92fadeb883752c8107c8f', plugin=payment_plugin, amount=size, mode=mode))
    # Nicehash
    score.append(test_single_node_payment('037659a0ac8eb3b8d0a720114efc861d3a940382dcfa1403746b4f8f6b2e8810ba', plugin=payment_plugin, amount=size, mode=mode))

    elapsed = int(time.time() - start_time)
    print(f"completed test payments in {elapsed}s")
    results = {'success': 0, 'failure':0, 'indeterminate':0}
    for s in score:
        if s.result == Result.SUCCESS:
            results['success'] += 1
        elif s.result == Result.FAILED:
            results['failure'] += 1
        else:
            results['indeterminate'] += 1
    print(results)

    # Random CLN node
    # test_single_node_payment('028945e8999d81eb1e0c1999b54a6f24ef555456b11a0d58ec00bca5eee94384f6', plugin='xpay')


if __name__ == '__main__':
    run(mode='grpc')
