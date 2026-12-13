"""Uc ana kavsak icin sabit zamanli (baseline) sinyal programlarini uretir.
Her kavsagin mevcut faz yapisi korunur, sureler .env degerlerine gore ayarlanir.
"""
import os
import xml.etree.ElementTree as ET

NET = os.getenv("NET_FILE", "sumo_network/hewlett.net.xml")
OUT = os.getenv("TLS_ADD_FILE", "sumo_network/tls_fixed.add.xml")
TLS_IDS = os.getenv(
    "TLS_IDS",
    "cluster_14337420202_261369056,"
    "joinedS_14337420223_cluster_14337420234_261369058,"
    "cluster_14337420261_261397253",
).split(",")
CYCLE = int(os.getenv("FIXED_CYCLE_S", "80"))
YELLOW = int(os.getenv("FIXED_YELLOW_S", "4"))
ALL_RED = int(os.getenv("FIXED_ALLRED_S", "2"))
PROGRAM_ID = os.getenv("FIXED_PROGRAM_ID", "fixed")


def kind(state):
    if "y" in state or "Y" in state:
        return "y"
    if "G" in state or "g" in state:
        return "g"
    return "r"


def main():
    root = ET.parse(NET).getroot()
    add = ET.Element("additional")
    for tid in TLS_IDS:
        logic = next(l for l in root.findall("tlLogic") if l.get("id") == tid)
        prog = ET.SubElement(add, "tlLogic", id=tid, type="static", programID=PROGRAM_ID, offset="0")
        kinds = [kind(ph.get("state")) for ph in logic.findall("phase")]
        fixed = kinds.count("y") * YELLOW + kinds.count("r") * ALL_RED
        green = (CYCLE - fixed) // max(1, kinds.count("g"))
        dur = {"y": YELLOW, "r": ALL_RED, "g": green}
        total = 0
        for ph, k in zip(logic.findall("phase"), kinds):
            d = dur[k]
            total += d
            ET.SubElement(prog, "phase", duration=str(d), state=ph.get("state"))
        print(f"{tid}: {len(prog)} faz, cevrim {total} s")
    # Baslangicta sabit zamanli programi aktif et (WAUT)
    ET.SubElement(add, "WAUT", id="start_fixed", refTime="0", startProg=PROGRAM_ID)
    for tid in TLS_IDS:
        ET.SubElement(add, "wautJunction", wautID="start_fixed", junctionID=tid)
    ET.indent(add)
    ET.ElementTree(add).write(OUT, encoding="utf-8", xml_declaration=True)


if __name__ == "__main__":
    main()
