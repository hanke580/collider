"""Values built around the type widths (the paper's "Generating Values").

A 32-bit truncation gives a *visibly* wrong answer only when the low 32 bits of
the argument land in the window the code treats specially. Random or
digit-maximal values almost never do, so the values are constructed: the
pairs N and N + 2^w, both neighbours of every width, and the sign sentinels.
"""
import struct

INT64_MIN, INT64_MAX = -2**63, 2**63 - 1
UINT64_MAX = 2**64 - 1

# Widths at which a value is narrowed in practice: u8, u16, 24-bit fields, the
# int32 sign bit, uint32, the double mantissa, the int64 sign bit, uint64.
WIDTHS = (8, 16, 24, 31, 32, 53, 63, 64)


def width_neighbours(lo=INT64_MIN, hi=INT64_MAX):
    """Both neighbours of every width, both signs, plus the sign sentinels."""
    out = {0, 1, -1, 100, -100}
    for w in WIDTHS:
        for d in (-2, -1, 0, 1, 2):
            out.add(2**w + d)
            out.add(-(2**w + d))
    return sorted(x for x in out if lo <= x <= hi)


def pow2_ladder(lo=INT64_MIN, hi=INT64_MAX, kmin=4, kmax=64):
    """2^k - 1, 2^k, 2^k + 1 for every k: finds hard-coded power-of-two caps
    (2^22 in TiDB LPAD) that are not type widths."""
    out = set()
    for k in range(kmin, kmax + 1):
        for d in (-1, 0, 1):
            out.add(2**k + d)
    return sorted(x for x in out if lo <= x <= hi)


# The collision check ('wrap') at every width and sign. Two inputs that differ by 2^w
# must not behave identically. N >= 0 and N + 2^w: the value was cut to w bits.
# N < 0 and N + 2^w (the unsigned w-bit pattern of N): an unsigned value was
# read as signed, e.g. 2^64 - 3 used as -3.
WRAP_WIDTHS = (8, 16, 32, 64)


def wrap_grid(unsigned64=False, kind='int', surface='function'):
    """(sign, width) pairs the collision check tries, narrowest first, so a
    finding names the narrowest width that collides. Digits inside a string
    are probed upward only, and at 2^64 on every engine (a string holds any
    number of digits, whatever the engine's integer range). Statement slots
    try every width too: a predicate that reads an integer as a bool keeps its
    low byte, a stored INT8 its low 8 bits."""
    widths = WRAP_WIDTHS
    grid = []
    for w in widths:
        if w < 64 or unsigned64 or kind == 'str-int':
            grid.append(('pos', w))
    if kind != 'str-int':
        # N + 2^64 for N < 0 is an integer only where the engine has an unsigned
        # 64-bit type; elsewhere it is parsed as a DECIMAL or REAL, and a different
        # answer is a type difference, not a narrowing
        grid += [('neg', w) for w in widths if w < 64 or unsigned64]
    return grid


# --- floating point -------------------------------------------------------
FLT_MAX = struct.unpack('<f', struct.pack('<I', 0x7f7fffff))[0]
FLT_MIN_NORMAL = struct.unpack('<f', struct.pack('<I', 0x00800000))[0]
FLT_TRUE_MIN = struct.unpack('<f', struct.pack('<I', 0x00000001))[0]


def _next_double(x, up=True):
    b = struct.unpack('<q', struct.pack('<d', x))[0]
    b = b + 1 if (x >= 0) == up else b - 1
    return struct.unpack('<d', struct.pack('<q', b))[0]


def float32_overflow_point():
    """The first double that no longer rounds to a finite binary32
    (FLT_MAX + 2^103, half an ULP above FLT_MAX), and the last that does."""
    lo, hi = FLT_MAX, 3.5e38
    while _next_double(lo) < hi:
        mid = (lo + hi) / 2
        try:
            struct.pack('<f', mid)
            lo = mid
        except OverflowError:
            hi = mid
    # tighten to adjacent doubles
    while True:
        n = _next_double(lo)
        try:
            struct.pack('<f', n)
            lo = n
        except OverflowError:
            return lo, n


FLT_LAST_FINITE, FLT_FIRST_OVERFLOW = float32_overflow_point()

FLOAT_POOL = sorted({
    0.0, 1.0, 1.5,
    2.0**24 - 1, 2.0**24, 2.0**24 + 1, 2.0**53 - 1, 2.0**53, 2.0**53 + 2,
    FLT_TRUE_MIN, 1e-45, 1e-39, FLT_MIN_NORMAL,
    FLT_MAX, FLT_LAST_FINITE, FLT_FIRST_OVERFLOW, 1e39, 1e100, 1e308,
    1.7976931348623157e308, 5e-324,
    # the boundaries of float-to-integer casts: 2^31 and 2^32 with integral
    # neighbours, the double just below 2^63 (2^63 - 1024), 2^63 and 2^64
    2.0**31 - 1, 2.0**31, 2.0**31 + 1, 2.0**32, 2.0**63 - 1024, 2.0**63, 2.0**64,
})
FLOAT_POOL = sorted(set(FLOAT_POOL) | {-x for x in FLOAT_POOL if x})


# --- decimal widths --------------------------------------------------------
def decimal_digit_pool():
    """Integers at decimal digit widths that map onto binary storage:
    9/10 (int32), 18/19/20 (int64/uint64), 38/39 (decimal128), 65/66."""
    out = []
    for d in (9, 10, 18, 19, 20, 30, 31, 32, 33, 38, 39, 65, 66):
        out += [10**d - 1, 10**d]
    return out


def zero_padded_literal(int_digits, frac='000000', value='1'):
    """A decimal literal written with exactly int_digits integer digits."""
    return value.rjust(int_digits, '0') + ('.' + frac if frac else '')


# --- temporal ---------------------------------------------------------------
FRACTIONS = ['', '.4', '.5', '.499999', '.4999995', '.4999999', '.5000000',
             '.9999995', '.9999999', '.123456789']
DATETIME_EDGES = ['9999-12-31 23:59:59', '9999-12-31 23:59:59.999999',
                  '9999-12-31 15:59:59', '9999-12-31 16:00:00',
                  '1000-01-01 00:00:00', '0001-01-01 00:00:00',
                  '1970-01-01 00:00:00', '2038-01-19 03:14:07',
                  '2038-01-19 03:14:08']
TIME_FIELD_EDGES = ['23:59:59', '24:00:00', '24:00:01', '24:30:00',
                    '25:00:00', '23:60:00', '23:59:60']

# --- characters ---------------------------------------------------------------
CODEPOINTS = (list(range(0x00, 0x21)) +
              [0x7f, 0x80, 0xff, 0x100, 0x7ff, 0x800, 0xd7ff, 0xe000,
               0xfffd, 0xfffe, 0xffff, 0x10000, 0x10fffe, 0x10ffff])
SURROGATES = range(0xd800, 0xe000)

# --- depths and hard-coded limits --------------------------------------------
DEPTHS = [3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65]

# --- fractional constants against an integral or lower-precision column --------
ROUNDING = [-2.51, -2.5, -2.49, -1.5, -0.51, -0.5, -0.49,
            0.49, 0.5, 0.51, 1.5, 2.49, 2.5, 2.51]
