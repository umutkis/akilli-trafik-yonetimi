import os
import sumolib

NET = os.getenv("NET_FILE", "sumo_network/hewlett.net.xml")

net = sumolib.net.readNet(NET)
entries = []
exits = []

for edge in net.getEdges():
    if not edge.allows("passenger") or not edge.is_fringe():
        continue
    start = edge.getFromNode()
    end = edge.getToNode()
    if all(e.getFromNode() == end for e in start.getIncoming()):
        entries.append(edge)
    if all(e.getToNode() == start for e in end.getOutgoing()):
        exits.append(edge)

print("GIRIS YOLLARI:", len(entries))
for e in entries:
    print(e.getID(), "|", e.getName(), "|", round(e.getLength()), "m")

print()
print("CIKIS YOLLARI:", len(exits))
for e in exits:
    print(e.getID(), "|", e.getName(), "|", round(e.getLength()), "m")