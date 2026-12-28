"""Single values for tools/casts and the Rust version's cast: texts to parse, and numbers to write.
usage: generate_casts.py SEED COUNT"""
import random, struct, sys

random.seed(int(sys.argv[1]))
count = int(sys.argv[2])
TYPES = ["Bool", "I16", "I32", "I64", "F64", "Date32", "TsMicro"]
FIXED = """|0|-0|+0|1|-1|+1|--1|+-1|-|+| 1|1 | 1 |\\t1\\n|1 2|0x10|1_000|007|32767|32768|-32768|-32769|2147483647|2147483648|-2147483648|-2147483649
9223372036854775807|9223372036854775808|-9223372036854775808|-9223372036854775809|99999999999999999999999|1.0|1.|.5|.|-.5|1e5|1E5|1e+5|1e-5|1e|e5|1e400|-1e400|1e-400
1.7976931348623157e308|4.9e-324|2.2250738585072011e-308|0.1|123456789012345678901234567890|nan|NaN|NAN|-nan|+nan|inf|INF|-inf|+inf|infinity|-Infinity|infin|1.5f|1,5|1.2.3
t|T|tr|tru|true|TRUE| true |\\ttrue|f|fa|fal|fals|false|y|ye|yes|YES|n|no|on|of|off|OFF|o|2|yess|ż
2020-01-02|2020-1-2|2020-01-2|2020-1-02|2020-1-|2020-01|20200102|2020010|202001021|2020/01/02|20-01-02|0000-01-01|0001-01-01|9999-12-31|10000-01-01|2020-02-29|2021-02-29|2020-13-01|2020-00-01|2020-01-00|2020-01-32
+10000-01-01|-0001-01-01|-0012-05-06|+2020-1-2|-1-1-1|+5881580-07-11|+5881580-07-12|-5877641-06-23|-5877641-06-22|+2020-01-+2|+2020- 1-2|+99999999999-01-01|+2020-01-02T00:00:00| 2020-01-02|2020-01-02 |1970-01-01
2020-01-02T03:04:05|2020-01-02t03:04:05|2020-01-02 03:04:05|2020-01-02_03:04:05|2020-01-02  03:04:05|2020-01-02 03:04|2020-01-02 03|2020-01-02 030405|2020-01-02 0304|2020-01-02 0304056|2020-01-02 03040567|2020-01-02 030405Z|2020-01-02 030405+01
2020-01-02 03:04:05.|2020-01-02 03:04:05.1|2020-01-02 03:04:05.12|2020-01-02 03:04:05.123|2020-01-02 03:04:05.1234567|2020-01-02 03:04:05.123456789|2020-01-02 03:04:05.1234567891|2020-01-02 03:04:05.123456789123|2020-01-02 03:04:05.1234567891234567|2020-01-02 03:04:05.123456789123Z
2020-01-02 03:04:05Z|2020-01-02 03:04:05z|2020-01-02 03:04:05 Z|2020-01-02 03:04:05ZZ|2020-01-02 03:04:05+07|2020-01-02 03:04:05-0730|2020-01-02 03:04:05+07:30|2020-01-02 03:04:05 +07:30|2020-01-02 03:04:05  -08|2020-01-02 03:04:05+7|2020-01-02 03:04:05+23:59|2020-01-02 03:04:05+24:00|2020-01-02 03:04:05+07:99|2020-01-02 03:04:05UTC|2020-01-02 03:04:05 Europe/Berlin|2020-01-02 03:04:05.5+07:3|2020-01-02 03:04:05 
2020-01-02 24:00:00|2020-01-02 23:59:59|2020-01-02 23:59:60|2020-01-02 23:59:60.5|2020-01-02 23:59:61|2020-01-02 23:60:00|1969-12-31 23:59:59.9999999|1969-12-31 23:59:59.5|0001-01-01 00:00:00|0000-01-01 00:00:00|9999-12-31 23:59:59.999999|2020-01-01 00:30:00+01|1969-12-31 23:59:59.9999999+01|2020-01-02T"""
texts = [t for line in FIXED.split("\n") for t in line.split("|")]
for t in texts:
    for ty in TYPES: print(f"parse\t{ty}\t{t}")

ALPHABET = "0123456789" * 3 + "-:. T+Ze"
def mutated(s):
    s = list(s)
    for _ in range(random.randint(0, 2)):
        at = random.randrange(len(s) + 1)
        c = random.choice(ALPHABET)
        if random.random() < 0.3 and at < len(s): del s[at]
        elif random.random() < 0.6 and at < len(s): s[at] = c
        else: s.insert(at, c)
    return "".join(s)
def day(): return f"{random.randint(0, 9999):04}-{random.randint(1, 12):02}-{random.randint(1, 28):02}"
for _ in range(count):
    kind = random.choice(["int", "float", "day", "time"])
    if kind == "int": s = str(random.randint(-2 ** random.randint(1, 65), 2 ** random.randint(1, 65)))
    elif kind == "float": s = random.choice(["%.17g", "%.6g", "%.3f", "%e"]) % (random.uniform(-10, 10) * 10.0 ** random.randint(-30, 30))
    elif kind == "day": s = day()
    else: s = f"{day()}{random.choice('T ')}{random.randint(0, 23):02}:{random.randint(0, 59):02}:{random.randint(0, 59):02}" + random.choice(["", ".5", ".123456", "Z", "+0530", ".25-03:00"])
    s = mutated(s)
    for ty in TYPES: print(f"parse\t{ty}\t{s}")

def double(x): return struct.unpack("<q", struct.pack("<d", x))[0]
def write(kind, v, utc="-"): print(f"write\t{kind}\t{utc}\t{v}")
for v in [0, 1]: write("Bool", v)
for v in [0, 1, -1, 2**63 - 1, -2**63]: write("I64", v); write("U64", v)
for bits in range(0, 65536, 1 if count > 1000 else 37): write("Half", double(struct.unpack("<e", struct.pack("<H", bits))[0]))
for x in [0.0, -0.0, 1.0, 0.1, 1e15, 1e16, 1e17, 123456789012345680.0, 1e-4, 1e-5, 1.5e-5, 1e12, 1e13, 1e14, 1.5e13, 1e-6, 1e-7, float("inf"), float("-inf"), float("nan"), 5e-324, 1.7976931348623157e308]:
    write("Double", double(x))
    if abs(x) < 3e38 or x in (float("inf"), float("-inf")) or x != x: write("Float", double(struct.unpack("<f", struct.pack("<f", x))[0]))
for _ in range(count):
    write("Double", random.getrandbits(64) - 2**63)
    write("Double", double(round(random.uniform(-1e6, 1e6), random.randint(0, 6)) * 10.0 ** random.randint(-12, 14)))
    write("Float", double(struct.unpack("<f", struct.pack("<I", random.getrandbits(32)))[0]))
    write("Float", double(struct.unpack("<f", struct.pack("<f", round(random.uniform(-1e4, 1e4), 2) * 10.0 ** random.randint(-9, 11)))[0]))
for v in [0, 1, -1, 18262, -719528, -719529, 2932896, 2932897, 95026236, 95026237, -96465292, -96465293, 2**31 - 1, -2**31]: write("Date", v)
for v in [0, 1, -1, 999, 1000, 1001, -999, -1000, 2**62, -2**62] + [random.randint(-2 ** b, 2 ** b) for b in range(8, 63) for _ in range(3)]:
    for k in ["Seconds", "Millis", "Micros", "Nanos"]: write(k, v); write(k, v, "utc")
    write("DayMillis", v)
