# Input: kubectl get capabilitydiscoveries -o json (one consistent Kubernetes list).
INDEX(.items[]; .metadata.name) as $objects |
def page($id): $objects[$id].status // error("missing discovery page " + $id);
def fragment($id):
  page($id) | .fragment // ([.fragments[] | fragment(.)] | join(""));
def pages($id):
  page($id) |
  if has("fragments") then fragment($id) | fromjson
  else ., (.pages[]? | pages(.)) end;
reduce pages("cluster") as $p
  ({}; .conditions += ($p.conditions // []) |
       .facts += (($p.facts // {}) | del(.runtimeClasses, .storageClasses, .snapshotClasses, .classlessCSIDrivers)) |
       .facts.classlessCSIDrivers += ($p.facts.classlessCSIDrivers // []) |
       .facts.runtimeClasses += ($p.facts.runtimeClasses // []) |
       .facts.storageClasses += ($p.facts.storageClasses // []) |
       .facts.snapshotClasses += ($p.facts.snapshotClasses // []) |
       .capabilities += ($p.capabilities // []) |
       .nodes += ($p.nodes // []))
