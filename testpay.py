#!/usr/bin/env python3
import json
import re
import subprocess
import time

# from pyln.client import Millisatoshi
# from pyln.proto.invoice import (
#     Invoice, RouteHint, RouteHintSet, bech32_encode, bitarray_to_u5, bitstring,
#     coincurve, encode_fallback, hashlib, shorten_amount, tagged, tagged_bytes)
# from pyln.proto.onion import RoutingOnion, chacha20_stream, ecdh, TlvPayload

from fakeinvoice import testinvoice
from enum import Enum

from pathlib import Path
import grpc
from pyln.grpc import node_pb2_grpc, node_pb2
from google.protobuf.json_format import MessageToDict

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
stub = node_pb2_grpc.NodeStub(channel)


def test_info(pay_plugin: str, size_msat: int):
    info = stub.Getinfo(node_pb2.GetinfoRequest())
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

    def __repr__(self):
        return f'<self.result, self.paid_msat, self.invoice>'


def available_htlc_slots():
    """minimum htlc slots available when using any channel"""

    listpeerchannels = stub.ListPeerChannels(node_pb2.ListpeerchannelsRequest())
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


def pending_payments():
    """HTLCs still in flight from ongoing payment attempts."""

    request = node_pb2.ListsendpaysRequest()
    request.status = node_pb2.ListsendpaysRequest.ListsendpaysStatus.PENDING
    listsendpays = stub.ListSendPays(request)
    pending = MessageToDict(listsendpays)
    if 'payments' in pending:
        return pending['payments']
    return []


def wait_pending(timeout: int):
    """Wait up for htlcs from ongoing payment attempts to clear."""
    for _ in range(0, int(2 * timeout)):
        pending = pending_payments()
        if len(pending) < 1:
            break
        time.sleep(0.5)
        if _ == 239:
            raise Exception(f'Previous payment attempt has not cleared after 120s: {pending}')

def listsendpays_data(invoice=None, label=None):
    """Fetch and filter listsendpays output by the payment invoice."""
    if not invoice and not label:
        return []
    # FIXME: Add label lookup
    if not invoice:
        return []

    attempts = []

    listsendpays = stub.ListSendPays(node_pb2.ListsendpaysRequest())

    for pay in MessageToDict(listsendpays)['payments']:
        if 'bolt11' in pay and pay['bolt11'] == invoice:
            attempts.append(pay)
    return attempts


def process_xpay_result(err, amount, invoice: str):
    """evaluate xpay output for payment test"""
    pattern = r"code: Some\((\d{3})\)"
    re_error_code = re.search(pattern, err.details())
    if re_error_code:
        code = int(re_error_code.group(1))
    else:
        raise Exception(f"Couldn't extract the xpay error from {err.details()}")
    if code == 203:
        # A CLN node running the paytest plugin will r2yyeturn 0x400F:
        # incorrect_or_unknown_payment_details once it agregates all parts
        return PayResult(Result.SUCCESS, err.details(), code, amount, invoice)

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
        return PayResult(Result.FAILED, err.details(), code, amount, invoice)

    print(f'unhandled xpay result code: {code}')
    raise Exception('add handler for xpay {code}: {erro.details()}')


def pay_with_xpay(node_id, amount=1000000, timeout=10):
    """Make a single xpay attempt via grpc and translate the error response to
    a probe result."""
    invoice = testinvoice(node_id, amount)

    request = node_pb2.XpayRequest()
    request.invstring = invoice
    request.retry_for = timeout
    # FIXME: Set the maxfee - AttributeError: Assignment not allowed to message
    # field "maxfee" in protocol message object.
    # request.maxfee = Amount(msat=int(amount*.02))
    try:
        # We should never success here
        result = stub.Xpay(request)
    except grpc._channel._InactiveRpcError as err:
        return process_xpay_result(err, amount, invoice)

    raise Exception("this payment should not have succeeded.")


def process_pay_result(err, amount, invoice):
    """Process a pay plugin attempt via grpc.  Translate the response to an
    appropriate probe result."""
    pattern = r"code: Some\((\d{3})\)"
    re_error_code = re.search(pattern, err.details())
    if re_error_code:
        code = int(re_error_code.group(1))
    else:
        raise Exception(f"Couldn't extract the xpay error from {err.details()}")
    print(code)
    if code == 203:
        # A CLN node running the paytest plugin will r2yyeturn 0x400F:
        # incorrect_or_unknown_payment_details once it agregates all parts
        return PayResult(Result.SUCCESS, err.details(), code, amount, invoice)
    elif code == 209:
        print(err)
        import sys
        sys.exit(0)
    elif code == 210:
        print(err)
        return PayResult(Result.UNKNOWN, err.details(), code, amount, invoice)
    print(f'unhandled pay result code: {code}')
    return PayResult(Result.FAILED, "", code, amount, invoice)


def pay_with_pay(node_id, amount=1000000, timeout=10):
    invoice = testinvoice(node_id, amount)

    request = node_pb2.PayRequest()
    request.bolt11 = invoice
    request.retry_for = timeout
    # FIXME: Set the maxfee
    # request.maxfee = node_pb2.Amount(int(amount*.02))

    try:
        stub.Pay(request)
    except grpc._channel._InactiveRpcError as err:
        return process_pay_result(err, amount, invoice)

    raise Exception("this payment should not have succeeded.")


def make_a_payment(node_id, amount=1000000, plugin="pay", timeout=10):
    """Single payment attempt with pay or xpay"""
    if available_htlc_slots() < 3:
        print('too few htlc slots avialable')
        raise Exception('Too few outbound htlc slots available')

    # Xpay only does one payment attempt at a time.
    wait_pending(120)

    invoice = testinvoice(node_id, amount)
    if plugin not in ['pay', 'xpay']:
        raise Exception(f'{plugin} call support needs to be added')
    if plugin == 'pay':
        return pay_with_pay(node_id, amount, timeout)
    elif plugin == 'xpay':
        return pay_with_xpay(node_id, amount, timeout)

    pay_result = subprocess.run(pay_command, check=False, timeout=timeout*2+60,
                                stderr=subprocess.PIPE, stdout=subprocess.PIPE)
    if plugin == 'pay':
        assert pay_result.returncode == 1
    # print(pay_result)
    pay_output = json.loads(pay_result.stdout)
    faux_node = '026a04ab98d9e4774ad806e302dddeb63bea16b5cb5f223ee77478e861bb583eb3'

    if pay_output['code'] == 203:
        print(pay_output)
        # A CLN node running the paytest plugin will return 0x400F:
        # incorrect_or_unknown_payment_details once it agregates all parts
        if plugin == 'xpay' and 'incorrect_or_unknown_payment_details' in pay_output['message']:
            return PayResult(Result.SUCCESS, pay_output, amount, invoice=invoice)
        if pay_output['failcode'] == 16399 and pay_output['erring_node'] == faux_node:
            return PayResult(Result.SUCCESS, pay_output, amount, invoice=invoice)
        return PayResult(Result.FAILED, pay_output, 0, invoice=invoice)

    # xpay - disabled channels on route
    # {'code': 205, 'message': 'Failed: We could not find a usable set of paths.  The shortest path is 905987x1167x0->858132x1647x1->904965x1107x0->1x1x1, but 904965x1107x0/0 marked disabled by gossip message.'}
    if pay_output['code'] == 205:
        if "Failed: We could not find a usable set of paths." in pay_output['message']:
            # We don't have the htlc amount in the xpay response
            return PayResult(Result.FAILED, pay_output, 0, invoice=invoice)

    # xpay - probe success - unknown_next_peer
    # "message": "Failed after 1 attempts. We got a weird error (unknown_next_peer) for the invoice\'s route hint (1x1x1/1): disabling it for this payment. Then routing failed: We could not find a usable set of paths.  The destination has disabled 1 of 1 channels, leaving capacity only 0msat of 102000000msat."
    if pay_output['code'] == 209:
        if "(unknown_next_peer) for the invoice's route hint (1x1x1" in pay_output['message']:
            # We don't have the htlc amount in the xpay response
            return PayResult(Result.PARTIAL, pay_output, 0, invoice=invoice)
        return PayResult(Result.FAILED, pay_output, 0, invoice=invoice)

    # Multipart payment response
    if pay_output['code'] == 210:
        node_reached = False
        for part in pay_output['attempts']:
            if f'Unknown destination {faux_node}' in part['failreason']:
                if part['amount_msat'] == amount:
                    print(f'{node_id}: probe successful ({amount}sat)')
                    return PayResult(Result.SUCCESS, pay_output,
                                     part['amount_msat'], invoice=invoice)
                print(f'{node_id}: inconclusive (mpp attempted, at least one of which arrived)')
                return PayResult(Result.PARTIAL, pay_output, part['amount_msat'])
        return PayResult(Result.FAILED, pay_output, 0, invoice=invoice)

    raise Exception(f'unhandled pay response code: {pay_output}')


def test_single_node_payment(node_id, amount=1000000, plugin='pay'):
    """Create an invoice to a fake node behind a target node and ask core
    lightning to attempt a payment to it."""

    # Allow time for pending htlcs to clear from previous attmepts
    if available_htlc_slots() < 3:
        for _ in range(180):
            if available_htlc_slots() > 3:
                break
            time.sleep(1)
        raise Exception('too few htlc slots avialable')

    if plugin == 'pay':
        timeout = 10
    else:
        timeout = 60
    request = node_pb2.ListnodesRequest()
    request.id=bytes.fromhex(node_id)
    nodes = stub.ListNodes(request).nodes
    if len(nodes) < 1:
        raise Exception(f"Could not find node {node_id} in gossip")
    alias = nodes[0].alias

    print(f'testing {node_id}: {alias}')

    start_time = time.time()
    pay = make_a_payment(node_id, amount, plugin=plugin, timeout=timeout)
    if pay.result == Result.FAILED and plugin == 'pay':
        # The initial attempt is quick to minimize wasted pay plugin retries
        # when the probe was in fact successful. If it actually fails, give it
        # more time. Xpay fails fast, so a retry is unneeded.
        print('first attempt failed, retrying with longer timeout.')
        start_time = time.time()
        pay = make_a_payment(node_id, amount, plugin=plugin, timeout=60)

    pay.amount_msat = amount

    # if pay.result == Result.FAILED:
    #     print(pay.rpc_response)
    # FIXME: Move this to process xpay result.
    pay_attempts = listsendpays_data(invoice=pay.invoice)
    # print(pay_attempts)
    # if plugin == 'xpay':
    # xpay doesn't provide a payment id or label to correlate the attempt
    # to the failure message, but it does stop as soon as we get an
    # unknown_next_peer failure (probe success case.) Just use the last
    # payment attempt for this invoice.
    # FIXME: Verify these come in ordered
    if len(pay_attempts) < 1:
        print(pay)
        print(pay.rpc_response)
        # raise Exception("No htlc created to attempt this payment")
        if pay.code == 205 and 'message' in pay.rpc_response:
            # Xpay gives up here with no usable paths to try.
            if 'We could not find a usable set of paths' in pay.rpc_response['message']:
                print(f'{node_id} {pay.paid_msat}msat: {pay.result} '
                      f' attempts={len(pay_attempts)}')
            return
            # FIXME: test running out of paths with pay
        print(f'{node_id} {pay.paid_msat}msat: {pay.result} '
              f' attempts={len(pay_attempts)}')
        raise Exception("didn't try a payment?")

    if pay.result in [Result.SUCCESS, Result.PARTIAL]:
        # FIXME: For an mpp (versus a retry) we should check more than just the
        # last htlc.  Then we have to make sure each htlc reached the route
        # hint though.
        pay.htlc_amount_msat = int(pay_attempts[-1]['amountMsat']['msat'])
        pay.htlc_total_msat = int(pay_attempts[-1]['amountSentMsat']['msat'])
        if pay.htlc_amount_msat >= amount:
            pay.result = Result.SUCCESS
            pay.paid_msat = pay.htlc_amount_msat
    else:
        pass
        # FIXME: do I already populate the htlc_amount_msat field for a failure?
    # FIXME: extract details for pay plugin attempts also.

    elapsed = time.time() - start_time

    if pay.result in [Result.PARTIAL, Result.SUCCESS]:
        print(f'{node_id} {pay.paid_msat}msat: {pay.result} '
              f'fee={pay.htlc_total_msat - pay.htlc_amount_msat} '
              f'({(pay.htlc_total_msat - pay.htlc_amount_msat) / pay.htlc_amount_msat:.4%})'
              f' attempts={len(pay_attempts)}, duration={elapsed:.3f}s')
    else:
        print(f'{node_id} {pay.paid_msat}msat: {pay.result} '
              f' attempts={len(pay_attempts)}, duration={elapsed:.3f}s')
    # if pay.result is not Result.SUCCESS:
    #     print(pay.rpc_response)
    #     print(pay.invoice)
    #     print(pay_attempts)
    #     print('')


def run():
    """Execute payment attempts to a list of target nodes."""

    payment_plugin = "xpay"
    # xpay will sometimes split payments as small as 1000sat.  Without a way to
    # ask to avoid mpp, we have to keep the payment small.
    size = 100000
    print(test_info(payment_plugin, size))
    print(f"started {time.asctime(time.localtime())}")
    start_time = time.time()
    test_single_node_payment('03925ecce6de3ebcd5dfcc42c0eefc697ca136724225d4c32ee01b133cb87696c7', plugin=payment_plugin, amount=size)

    # Bitrefill Routing
    test_single_node_payment('030c3f19d742ca294a55c00376b3b355c3c90d61c6b6b39554dbc7ac19b141c14f', plugin=payment_plugin, amount=size)
    # tippin.me
    test_single_node_payment('03c2abfa93eacec04721c019644584424aab2ba4dff3ac9bdab4e9c97007491dda', plugin=payment_plugin, amount=size)
    # OpenNode.com
    test_single_node_payment('03abf6f44c355dec0d5aa155bdbdd6e0c8fefe318eff402de65c6eb2e1be55dc3e', plugin=payment_plugin, amount=size)
    # WalletOfSatoshi.com
    test_single_node_payment('035e4ff418fc8b5554c5d9eea66396c227bd429a3251c8cbc711002ba215bfc226', plugin=payment_plugin, amount=size)
    # Boltz
    test_single_node_payment('026165850492521f4ac8abd9bd8088123446d126f648ca35e60f88177dc149ceb2', plugin=payment_plugin, amount=size)
    # Boltz|CLN
    test_single_node_payment('02d96eadea3d780104449aca5c93461ce67c1564e2e1d73225fa67dd3b997a6018', plugin=payment_plugin, amount=size)
    # breez.diem.lsp
    test_single_node_payment('0264a62a4307d701c04a46994ce5f5323b1ca28c80c66b73c631dbcb0990d6e835', plugin=payment_plugin, amount=size)
    # ACINQ
    test_single_node_payment('03864ef025fde8fb587d989186ce6a4a186895ee44a926bfc370e2c366597a3f8f', plugin=payment_plugin, amount=size)
    # Binance
    test_single_node_payment('03a1f3afd646d77bdaf545cceaf079bab6057eae52c6319b63b5803d0989d6a72f', plugin=payment_plugin, amount=size)
    # bfx-lnd0
    test_single_node_payment('033d8656219478701227199cbd6f670335c8d408a92ae88b962c49d4dc0e83e025', plugin=payment_plugin, amount=size)
    # bfx-lnd1
    test_single_node_payment('03cde60a6323f7122d5178255766e38114b4722ede08f7c9e0c5df9b912cc201d6', plugin=payment_plugin, amount=size)
    # Kraken
    test_single_node_payment('02f1a8c87607f415c8f22c00593002775941dea48869ce23096af27b0cfdcc0b69', plugin=payment_plugin, amount=size)
    # Azteco
    test_single_node_payment('02abfbe63425b1ba4f245af72a0a85ba16cd13365704655b2abfc13e53ad338e02', plugin=payment_plugin, amount=size)
    # okx
    test_single_node_payment('0294ac3e099def03c12a37e30fe5364b1223fd60069869142ef96580c8439c2e0a', plugin=payment_plugin, amount=size)
    # block
    test_single_node_payment('027100442c3b79f606f80f322d98d499eefcb060599efc5d4ecb00209c2cb54190', plugin=payment_plugin, amount=size)
    # Strike
    test_single_node_payment('03c8e5f583585cac1de2b7503a6ccd3c12ba477cfd139cd4905be504c2f48e86bd', plugin=payment_plugin, amount=size)
    # River 1
    test_single_node_payment('03037dc08e9ac63b82581f79b662a4d0ceca8a8ca162b1af3551595b8f2d97b70a', plugin=payment_plugin, amount=size)
    # River 2
    test_single_node_payment('03aab7e9327716ee946b8fbfae039b0db85356549e72c5cca113ea67893d0821e5', plugin=payment_plugin, amount=size)
    # Blockstream Store
    test_single_node_payment('02df5ffe895c778e10f7742a6c5b8a0cefbe9465df58b92fadeb883752c8107c8f', plugin=payment_plugin, amount=size)
    # Nicehash
    test_single_node_payment('037659a0ac8eb3b8d0a720114efc861d3a940382dcfa1403746b4f8f6b2e8810ba', plugin=payment_plugin, amount=size)

    elapsed = int(time.time() - start_time)
    print(f"completed test payments in {elapsed}s")

    # Random CLN node
    # test_single_node_payment('028945e8999d81eb1e0c1999b54a6f24ef555456b11a0d58ec00bca5eee94384f6', plugin='xpay')


if __name__ == '__main__':
    run()
