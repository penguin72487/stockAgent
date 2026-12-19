"""Single-frame, externally authenticated Zstandard raw-content deltas. No file I/O."""
import ctypes as C
from hashlib import sha256
import re
import struct

MAX_SIZE = 32 << 20
_HEADER = struct.Struct('<4sBII32s')
_MAGIC = b'SAF1'
_ZSTD = b'\x28\xb5\x2f\xfd'
_LIB = C.CDLL('libzstd.so.1')
_P, _N, _I = C.c_void_p, C.c_size_t, C.c_int


def _fn(name, result, *args):
    fn = getattr(_LIB, 'ZSTD_' + name)
    fn.restype, fn.argtypes = result, args
    return fn


_version = _fn('versionNumber', C.c_uint)()
_err = _fn('isError', C.c_uint, _N)
_cc = _fn('createCCtx', _P)
_dc = _fn('createDCtx', _P)
_free_c = _fn('freeCCtx', _N, _P)
_free_d = _fn('freeDCtx', _N, _P)
_dict_c = _fn('CCtx_loadDictionary_advanced', _N, _P, _P, _N, _I, _I)
_dict_d = _fn('DCtx_loadDictionary_advanced', _N, _P, _P, _N, _I, _I)
_set_c = _fn('CCtx_setParameter', _N, _P, _I, _I)
_set_d = _fn('DCtx_setParameter', _N, _P, _I, _I)
_bound = _fn('compressBound', _N, _N)
_pack = _fn('compress2', _N, _P, _P, _N, _P, _N)
_unpack = _fn('decompressDCtx', _N, _P, _P, _N, _P, _N)
_extent = _fn('findFrameCompressedSize', _N, _P, _N)
_content = _fn('getFrameContentSize', C.c_ulonglong, _P, _N)


def _need(ok):
    if not ok:
        raise ValueError('invalid history frame or content identity')


def _check(value):
    _need(not _err(value))
    return value


def _valid(data):
    return type(data) is bytes and len(data) <= MAX_SIZE


def encode(data: bytes, donor: bytes) -> bytes:
    _need(_valid(data) and _valid(donor))
    payload = data
    mode = 0
    if data and data == donor:
        mode, payload = 2, b''
    elif len(data) >= 16:
        ctx = _cc()
        _need(ctx)
        try:
            _check(_set_c(ctx, 100, 3))  # compression level
            _check(_set_c(ctx, 101, 25))  # windowLog
            _check(_set_c(ctx, 201, 1))  # checksum
            if donor:
                _check(_dict_c(ctx, donor, len(donor), 1, 1))  # byRef, rawContent
            cap = _bound(len(data))
            buf = C.create_string_buffer(cap)
            n = _check(_pack(ctx, buf, cap, data, len(data)))
            if n < len(data):
                payload, mode = buf[:n], 1
        finally:
            _free_c(ctx)
    return _HEADER.pack(_MAGIC, mode, len(data), len(donor), sha256(donor).digest()) + payload


def decode(frame: bytes, donor: bytes, size: int, expected_sha256: str) -> bytes:
    _need(type(size) is int and 0 <= size <= MAX_SIZE and _valid(donor)
          and type(frame) is bytes and _HEADER.size <= len(frame) <= size + _HEADER.size
          and type(expected_sha256) is str and re.fullmatch('[0-9a-f]{64}', expected_sha256))
    magic, mode, original, donor_size, donor_hash = _HEADER.unpack_from(frame)
    _need(magic == _MAGIC and mode in (0, 1, 2) and original == size and donor_size == len(donor)
          and sha256(donor).digest() == donor_hash)
    body = frame[_HEADER.size:]
    if mode == 2:
        _need(not body and size == len(donor) and size > 0)
        out = donor
    elif mode == 0:
        _need(len(body) == size)
        out = body
    else:
        _need(5 < len(body) < size and body[:4] == _ZSTD)
        flag = body[4]
        _need(flag & 31 == 4)  # mandatory checksum, no reserved bits or dictionary ID
        if not flag & 32:
            descriptor = body[5]
            base = 1 << (10 + (descriptor >> 3))
            _need(base + (base // 8) * (descriptor & 7) <= MAX_SIZE)
        _need(_content(body, len(body)) == size and _check(_extent(body, len(body))) == len(body))
        ctx = _dc()
        _need(ctx)
        try:
            _check(_set_d(ctx, 100, 25))  # max windowLog
            if donor:
                _check(_dict_d(ctx, donor, len(donor), 1, 1))
            buf = C.create_string_buffer(size)
            n = _check(_unpack(ctx, buf, size, body, len(body)))
            _need(n == size)
            out = buf.raw
        finally:
            _free_d(ctx)
    _need(len(out) == size and sha256(out).hexdigest() == expected_sha256)
    return out
