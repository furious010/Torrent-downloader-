# Usage: python combine.py "movie.mkv"   (parts movie.mkv.part1of4 ... same folder)
import sys, glob, re
name = sys.argv[1]
parts = sorted(glob.glob(glob.escape(name) + ".part*of*"),
               key=lambda p: int(re.search(r"part(\d+)of", p).group(1)))
print("Joining:", parts)
with open(name, "wb") as out:
    for p in parts:
        with open(p, "rb") as f:
            while chunk := f.read(8 * 1024 * 1024):
                out.write(chunk)
print("Done:", name)
