"""Ağdaki ışıklı kavşakları listeler ve aynı hat üzerinde peş peşe 3'lü aday grupları önerir."""
import sys, math, itertools
import sumolib

net = sumolib.net.readNet(sys.argv[1])
tls = []
for t in net.getTrafficLights():
    nodes = {c[0].getEdge().getToNode() for c in t.getConnections()}
    x = sum(n.getCoord()[0] for n in nodes) / len(nodes)
    y = sum(n.getCoord()[1] for n in nodes) / len(nodes)
    tls.append((t.getID(), x, y))
print(f"Toplam ışıklı kavşak: {len(tls)}")

d = lambda a, b: math.hypot(a[1] - b[1], a[2] - b[2])
cands = []
for a, b, c in itertools.permutations(tls, 3):
    ab, bc, ac = d(a, b), d(b, c), d(a, c)
    if a[0] < c[0] and 60 <= ab <= 800 and 60 <= bc <= 800 and ac > 0.8 * (ab + bc):
        cands.append((ab + bc, a, b, c, ab, bc))
cands.sort(key=lambda r: r[0])
print(f"Aday 3'lü grup sayısı: {len(cands)}\n")
for tot, a, b, c, ab, bc in cands[:5]:
    lon, lat = net.convertXY2LonLat(b[1], b[2])
    print(f"{a[0]}  --{ab:.0f} m--  {b[0]}  --{bc:.0f} m--  {c[0]}   (orta kavşak: {lat:.5f}, {lon:.5f})")

print("\nTüm ışıklı kavşaklar (ID, enlem, boylam):")
for t in tls:
    lon, lat = net.convertXY2LonLat(t[1], t[2])
    print(f"  {t[0]}  {lat:.5f}, {lon:.5f}")
