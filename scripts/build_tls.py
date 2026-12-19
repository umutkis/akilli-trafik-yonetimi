import json
import os
import xml.etree.ElementTree as ET

NET = os.getenv("NET_FILE", "sumo_network/hewlett.net.xml")
PLANS = os.getenv("SIGNAL_PLANS_FILE", "sumo_network/signal_plans.json")
OUT = os.getenv("TLS_ADD_FILE", "sumo_network/tls_fixed.add.xml")
YELLOW = int(os.getenv("FIXED_YELLOW_S", "4"))
START_PROGRAM = os.getenv("FIXED_PROGRAM_ID", "fixed")


def is_green(state):
    return "y" not in state.lower() and "g" in state.lower()


def main():
    with open(PLANS, encoding="utf-8") as handle:
        config = json.load(handle)
    root = ET.parse(NET).getroot()
    add = ET.Element("additional")
    for tls_id, plans in config["green_seconds"].items():
        logic = next(l for l in root.findall("tlLogic") if l.get("id") == tls_id)
        states = [phase.get("state") for phase in logic.findall("phase")]
        for name, greens in plans.items():
            if len(greens) != sum(is_green(s) for s in states):
                raise SystemExit(f"{tls_id} {name}: yesil faz sayisi uyusmuyor")
            remaining = iter(greens)
            durations = [next(remaining) if is_green(s) else YELLOW for s in states]
            if sum(durations) != config["cycle_s"]:
                raise SystemExit(f"{tls_id} {name}: cevrim {sum(durations)} s")
            program = ET.SubElement(add, "tlLogic", id=tls_id, type="static", programID=name, offset="0")
            for state, duration in zip(states, durations):
                ET.SubElement(program, "phase", duration=str(duration), state=state)
            print(f"{tls_id[:12]} {name}: {durations}")
    ET.SubElement(add, "WAUT", id="start_fixed", refTime="0", startProg=START_PROGRAM)
    for tls_id in config["green_seconds"]:
        ET.SubElement(add, "wautJunction", wautID="start_fixed", junctionID=tls_id)
    ET.indent(add)
    ET.ElementTree(add).write(OUT, encoding="utf-8", xml_declaration=True)


if __name__ == "__main__":
    main()