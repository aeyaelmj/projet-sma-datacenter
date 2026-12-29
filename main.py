import time
from agents import *

kb = KnowledgeBase()
capteurs = {n: Sensor(n, L) for n, (L, w) in BAIES.items()}
racks = {n: RackAgent(n, kb) for n in BAIES}
crac, workload, energy = CRACAgent(), WorkloadAgent(), EnergyAgent()

def cycle(numero, strategie, panne=None):
    for n, r in racks.items():
        r.p = 0.0
        capteurs[n].publier(0.0, numero)  # 1. mesures
    needs = energy.attendre("need", set(racks), numero)
    parts = strategie.allocate(energy, needs, numero, panne)  # 2. coordination
    crac.fini.clear()
    energy.mqtt.publish("dc/crac/1/setpoint", parts, "kW", retain=True)  # 3. commande
    if not crac.fini.wait(5):
        raise SystemExit("Le CRAC ne répond pas")
    time.sleep(0.3)
    temps = {n: capteurs[n].read(parts[n]) for n in parts}
    utilites = [racks[n].f.evaluate(temps[n], parts[n]) for n in parts]
    violations = sum(racks[n].f.w * max(0, temps[n] - T_MAX, T_MIN - temps[n]) for n in parts)
    it = sum(BAIES[n][0] for n in parts)
    pue = (it + sum(parts.values())) / it
    jain = sum(utilites) ** 2 / (len(utilites) * sum(u * u for u in utilites))
    print("   parts :", {n: round(p, 2) for n, p in sorted(parts.items())})
    print(f"   utilité={sum(utilites):.1f}  violations={violations:.1f}  "
          f"froid={sum(parts.values()):.2f} kW  PUE={pue:.2f}  Jain={jain:.3f}")
    print("   migration :", workload.migrate(temps))
    return sum(utilites)

resultats = {}
scenarios = [("Sans coordination", Selfish()), ("Pire Nash", Nash()),
             ("Consensus", Consensus()), ("Optimum central", Central())]
for i, (nom, s) in enumerate(scenarios, 1):
    print(f"\n{i}. {nom}")
    resultats[nom] = cycle(i, s)

print(f"\nPrix de l'anarchie = {resultats['Optimum central'] / resultats['Pire Nash']:.3f}")
print("\n5. Panne de l'agent r2 pendant le consensus")
cycle(5, Consensus(), panne=racks["r2"])