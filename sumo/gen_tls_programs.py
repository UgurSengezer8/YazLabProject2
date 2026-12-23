"""Seçilen kavşaklar için önceden tanımlı sinyal planlarını üretir.

Her kavşak için ağdaki orijinal statik plandan yola çıkarak 5 plan yazılır:
  fixed        : orijinal plan (sabit zamanlı kontrol, karşılaştırma tabanı)
  main_medium  : ana yöne (K1->K3 hattı) biraz daha uzun yeşil
  main_high    : ana yöne belirgin şekilde uzun yeşil
  side_medium  : yan yola biraz daha uzun yeşil
  side_high    : yan yola belirgin şekilde uzun yeşil
Sarı ve tüm-kırmızı fazlar değiştirilmez. Oranlar config/control.json -> plans.

Kullanım: python3 sumo/gen_tls_programs.py
"""
import sys
from pathlib import Path
from xml.sax.saxutils import quoteattr

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from trafficlib import ROOT, load_control, corridor_info  # noqa: E402
import sumolib  # noqa: E402


def main():
    cfg = load_control()
    plans = cfg["plans"]
    net = sumolib.net.readNet(str(ROOT / cfg["sim"]["net_file"]), withPrograms=True)
    out = ["<additional>"]
    for alias, ci in corridor_info(net).items():
        phases, greens = ci["phases"], ci["greens"]
        print(f"{alias} ({ci['tls_id']}): {len(phases)} faz, yeşil fazlar {greens}, "
              f"ana yön fazı {ci['main_phase']}, yan yön fazı {ci['side_phase']}, "
              f"ana şerit {len(ci['main_lanes'])}, yan şerit {len(ci['side_lanes'])}")
        variants = [("fixed", None, "fixed")]
        for direction in ("main", "side"):
            for level in ("medium", "high"):
                variants.append((f"{direction}_{level}", ci[f"{direction}_phase"], level))
        for plan_name, favored, level in variants:
            ratio = plans[level]
            out.append(f'    <tlLogic id={quoteattr(ci["tls_id"])} type="static" programID="{plan_name}" offset="0">')
            for i, p in enumerate(phases):
                dur = float(p.duration)
                if i in greens and favored is not None:
                    factor = ratio["favor"] if i == favored else ratio["others"]
                    dur = min(max(round(dur * factor), plans["min_green_s"]), plans["max_green_s"])
                out.append(f'        <phase duration="{dur:g}" state="{p.state}"/>')
            out.append("    </tlLogic>")
    out.append("</additional>")
    target = ROOT / cfg["sim"]["tls_programs_file"]
    target.write_text("\n".join(out) + "\n")
    print(f"Yazıldı: {target.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
