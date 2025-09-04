#!/usr/bin/env python3
import json
import os
from binascii import unhexlify
from collections import namedtuple
from decimal import Decimal

from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import hashes, hmac
from pyln.client import Millisatoshi
from pyln.proto.invoice import (
    Invoice, RouteHint, RouteHintSet, bech32_encode, bitarray_to_u5, bitstring,
    coincurve, encode_fallback, hashlib, shorten_amount, tagged, tagged_bytes)
from pyln.proto.onion import RoutingOnion, chacha20_stream, ecdh, TlvPayload
from pyln.proto.primitives import PrivateKey, Secret

# Something we don't have a preimage for, and allows downstream nodes
# to recognize this as a test payment.
PAYMENT_HASH = "AA" * 16 + os.urandom(16).hex()

# The private key used for the final hop. Well-known so the
# penultimate hop can decode the onion.
PRIVKEY = PrivateKey(b"\xAA" * 32)
PUBKEY = PRIVKEY.public_key()


KeySet = namedtuple("KeySet", ["rho", "mu", "um", "pad", "gamma", "pi", "ammag"])


def generate_key(secret: bytes, prefix: bytes):
    h = hmac.HMAC(prefix, hashes.SHA256(), backend=default_backend())
    h.update(secret)
    return h.finalize()


def generate_keyset(secret: Secret) -> KeySet:
    types = [bytes(f, "ascii") for f in KeySet._fields]
    keys = [generate_key(secret.data, t) for t in types]
    return KeySet(*keys)


class MyInvoice(Invoice):
    def __init__(self, *args, **kwargs):
        Invoice.__init__(self, *args, **kwargs)
        self.features = 0

    def encode(self, privkey):
        if self.amount:
            amount = Decimal(str(self.amount))
            # We can only send down to millisatoshi.
            if amount * 10 ** 12 % 10:
                raise ValueError(
                    f"Cannot encode {self.amount}: too many decimal places"
                )

            amount = self.currency + shorten_amount(amount)
        else:
            amount = self.currency if self.currency else ""

        hrp = "ln" + amount

        # Start with the timestamp
        data = bitstring.pack("uint:35", self.date)

        # Payment hash
        data += tagged_bytes("p", self.paymenthash)
        tags_set = set()

        if self.route_hints is not None:
            for rh in self.route_hints.route_hints:
                data += tagged_bytes("r", rh.to_bytes())

        if self.features != 0:
            b = f"{self.features:x}"
            if len(b) % 2 == 1:
                b = "0" + b
            data += tagged_bytes("9", unhexlify(b))

        for k, v in self.tags:

            # BOLT #11:
            #
            # A writer MUST NOT include more than one `d`, `h`, `n` or `x` fields,
            if k in ("d", "h", "n", "x"):
                if k in tags_set:
                    raise ValueError(f"Duplicate '{k}' tag")

            if k == "r":
                pubkey, channel, fee, cltv = v
                route = (
                    bitstring.BitArray(pubkey)
                    + bitstring.BitArray(channel)
                    + bitstring.pack("intbe:64", fee)
                    + bitstring.pack("intbe:16", cltv)
                )
                data += tagged("r", route)
            elif k == "f":
                data += encode_fallback(v, self.currency)
            elif k == "d":
                data += tagged_bytes("d", v.encode())
            elif k == "s":
                data += tagged_bytes("s", v)
            elif k == "x":
                # Get minimal length by trimming leading 5 bits at a time.
                expirybits = bitstring.pack("intbe:64", v)[4:64]
                while expirybits.startswith("0b00000"):
                    expirybits = expirybits[5:]
                data += tagged("x", expirybits)
            elif k == "h":
                data += tagged_bytes("h", hashlib.sha256(v.encode("utf-8")).digest())
            elif k == "n":
                data += tagged_bytes("n", v)
            else:
                # FIXME: Support unknown tags?
                raise ValueError(f"Unknown tag {k}")

            tags_set.add(k)

        # BOLT #11:
        #
        # A writer MUST include either a `d` or `h` field, and MUST NOT include
        # both.
        if "d" in tags_set and "h" in tags_set:
            raise ValueError("Cannot include both 'd' and 'h'")
        if "d" not in tags_set and "h" not in tags_set:
            raise ValueError("Must include either 'd' or 'h'")

        # We actually sign the hrp, then data (padded to 8 bits with zeroes).
        privkey = coincurve.PrivateKey(secret=bytes(unhexlify(privkey)))
        data += privkey.sign_recoverable(
            bytearray([ord(c) for c in hrp]) + data.tobytes()
        )

        return bech32_encode(hrp, bitarray_to_u5(data))


def testinvoice(destination, amount=None, network='bitcoin', **kwargs):
    if amount is not None:
        amount = Millisatoshi(amount).to_btc()

    currency = {
        'bitcoin': 'bc',
        'regtest': 'bcrt',
        'signet': 'tb',
        'testnet': 'tb',
        'liquid-regtest': 'ert',
        'liquid': 'ex',
    }[network]

    inv = MyInvoice(
        paymenthash=unhexlify(PAYMENT_HASH),
        amount=amount,
        currency=currency,
    )
    inv.pubkey = PUBKEY
    inv.tags.append(("d", f"Test invoice for {destination}"))

    # Payment_secret
    inv.tags.append(("s", os.urandom(32)))

    # The real magic is here: we add a routehint that tells the sender
    # how to get to this non-existent node. The trick is that it has
    # to go through the real destination.

    rh = RouteHint()
    rh.pubkey = unhexlify(destination)
    rh.short_channel_id = 1 << 40 | 1 << 16 | 1
    rh.fee_base_msat = 1
    rh.fee_proportional_millionths = 1
    rh.cltv_expiry_delta = 9
    rhs = RouteHintSet()
    rhs.add(rh)
    inv.route_hints = rhs

    inv.features |= 1 << 14  # payment secret
    inv.features |= 1 << 16  # basic_mpp
    inv.features |= 1 << 8  # TLV payloads

    return inv.encode(PRIVKEY.serializeCompressed().hex())
