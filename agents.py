import json, queue, threading
from datetime import datetime, timezone
import paho.mqtt.client as mqtt
from base_connaissances import BAIES, T_MIN, T_MAX

P_FROID = 13.0

class MqttClient:
    def __init__(self, nom, handler=None, topics=()):
        self.nom, self.statut = nom, f"sma/agent/{nom}/statut"
        if hasattr(mqtt, "CallbackAPIVersion"):
            self.c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=nom)
        else:
            self.c = mqtt.Client(client_id=nom)
        self.c.will_set(self.statut, self.message("offline"), qos=1, retain=True)  # LWT
        pret, restant = threading.Event(), [len(topics)]
        def on_connect(c, *args):
            c.publish(self.statut, self.message("online"), qos=1, retain=True)
            for t in topics:
                c.subscribe(t, qos=1)
            if not topics:
                pret.set()
        def on_subscribe(*args):
            restant[0] -= 1
            if restant[0] <= 0:
                pret.set()
        def on_message(c, u, m):
            try:
                data = json.loads(m.payload.decode())
            except ValueError:
                return
            handler(m.topic, data, m.retain)
        self.c.on_connect, self.c.on_subscribe = on_connect, on_subscribe
        if handler:
            self.c.on_message = on_message
        self.c.connect("localhost", 1883)
        self.c.loop_start()
        if not pret.wait(5):
            raise SystemExit("Pas de réponse de Mosquitto")

    def message(self, valeur, unite="", **extra):
        ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
        return json.dumps(dict(ts=ts, source=self.nom, valeur=valeur, unite=unite, **extra))

    def publish(self, topic, valeur, unite="", qos=1, retain=False, **extra):
        self.c.publish(topic, self.message(valeur, unite, **extra), qos=qos, retain=retain)

    def crash(self):  # coupure brutale : le broker publie le LWT
        self.c.loop_stop()
        self.c.socket().close()

class KnowledgeBase:
    def query(self, nom):
        L, w = BAIES[nom]
        return {"charge": L, "w": w, "tmin": T_MIN, "tmax": T_MAX}

class UtilityFunction:
    def __init__(self, w, c=1.0):
        self.w, self.c = w, c
    def evaluate(self, T, p):
        return 100 - self.w * max(0, T - T_MAX, T_MIN - T) - self.c * p

class Agent:
    def __init__(self, nom, topics=()):
        self.nom = nom
        self.mqtt = MqttClient(nom, self.perceive, topics)
    def perceive(self, topic, msg, retained):
        pass

class UtilityAgent(Agent):
    pass

class Sensor:
    def __init__(self, rack, L):
        self.rack, self.L = rack, L
        self.mqtt = MqttClient("capteur-" + rack)
    def read(self, p):  # température simulée
        return 22 + 2 * self.L - 1.5 * p
    def publier(self, p, cycle):
        self.mqtt.publish(f"dc/alleeA/rack/{self.rack}/inlet-temp",
                          self.read(p), "C", qos=0, cycle=cycle)

class RackAgent(UtilityAgent):
    def __init__(self, nom, kb):
        info = kb.query(nom)
        self.f = UtilityFunction(info["w"])
        self.p, self.demande_max = 0.0, 0.0
        base = f"dc/alleeA/rack/{nom}"
        super().__init__(nom, (base + "/inlet-temp", "dc/cooling/lambda/energy", "dc/crac/1/state"))

    def perceive(self, topic, msg, retained):
        if retained:
            return
        if topic.endswith("inlet-temp"):
            # S(t) = Model(S(t-1), O(t), A(t-1)) : on estime la charge
            L = (msg["valeur"] - 22 + 1.5 * self.p) / 2
            self.demande_max = max(0, (22 + 2 * L - T_MAX) / 1.5)
            self.mqtt.publish(f"dc/alleeA/rack/{self.nom}/need", self.demande_max,
                              "kW", cycle=msg["cycle"], w=self.f.w)
        elif topic == "dc/cooling/lambda/energy":
            if msg["k"] == 1:
                self.p = 0.0
            self.decide(msg["valeur"])
            self.mqtt.publish(f"dc/alleeA/rack/{self.nom}/demand", self.p, "kW",
                              cycle=msg["cycle"], k=msg["k"])
        else:
            self.p = msg["valeur"].get(self.nom, 0.0)

    def decide(self, prix):  # maximise utilité - prix (avec lissage)
        p = self.p + (1.5 * self.f.w - self.f.c - prix)
        self.p = min(max(p, 0), self.demande_max)

class Actuator:
    def apply(self, parts):
        return {n: round(p, 3) for n, p in parts.items()}

class CRACAgent(UtilityAgent):
    def __init__(self):
        self.actuator, self.fini = Actuator(), threading.Event()
        super().__init__("crac1", ("dc/crac/1/setpoint",))
    def perceive(self, topic, msg, retained):
        if not retained:
            etat = self.actuator.apply(msg["valeur"])
            self.mqtt.publish("dc/crac/1/state", etat, "kW", retain=True)
            self.fini.set()

class WorkloadAgent(UtilityAgent):
    def __init__(self):
        super().__init__("workload")
    def migrate(self, temps):
        chaudes = [n for n, T in temps.items() if T > T_MAX + 0.01]
        fraiches = [n for n, T in temps.items() if T < T_MAX - 0.01]
        if chaudes and fraiches:
            ordre = {"de": chaudes[0], "vers": fraiches[0]}
            self.mqtt.publish("dc/workload/1/migrate", ordre)
            return ordre
        return "aucune (pas de baie fraîche disponible)"

# Patron Strategy : un algorithme par scénario
def servir(needs, ordre):
    reste, parts = P_FROID, {}
    for n in ordre:
        parts[n] = min(needs[n][0], reste)
        reste -= parts[n]
    return parts

class Selfish:
    def allocate(self, energy, needs, cycle, panne):
        total = sum(d for d, w in needs.values())
        return {n: d * min(1, P_FROID / total) for n, (d, w) in needs.items()}

class Nash:  # pire équilibre
    def allocate(self, energy, needs, cycle, panne):
        return servir(needs, sorted(needs, key=lambda n: needs[n][1]))

class Central:
    def allocate(self, energy, needs, cycle, panne):
        return servir(needs, sorted(needs, key=lambda n: -needs[n][1]))

class Consensus:
    def allocate(self, energy, needs, cycle, panne):
        actifs, prix, ancien = set(needs), 0.0, 0.0
        parts = {n: 0.0 for n in actifs}
        for k in range(1, 501):
            if panne and k == 10:
                panne.mqtt.crash()
            energy.mqtt.publish("dc/cooling/lambda/energy", prix, "u/kW", cycle=cycle, k=k)
            rep = energy.attendre("demand", actifs, cycle, k)
            total = sum(rep.values())
            nouveau = max(0, prix + 0.2 * (2 * total - ancien - P_FROID))
            ecart = max(abs(rep[n] - parts.get(n, 0)) for n in rep)
            stable = ecart < 0.001 and abs(nouveau - prix) < 0.001 and set(rep) == set(parts)
            prix, ancien, parts = nouveau, total, rep
            if stable and (not panne or k > 10):
                print(f"   convergence en {k} itérations, prix = {prix:.2f}")
                return parts
        print("   délai dépassé : coupe proportionnelle")
        return Selfish().allocate(energy, needs, cycle, None)

class EnergyAgent(UtilityAgent):
    def __init__(self):
        self.boite = queue.Queue()
        super().__init__("energy", ("dc/alleeA/rack/+/need", "dc/alleeA/rack/+/demand",
                                    "sma/agent/+/statut"))
    def perceive(self, topic, msg, retained):
        self.boite.put((topic, msg, retained))

    def attendre(self, sorte, actifs, cycle, k=None):
        rep = {}
        while not actifs <= set(rep):
            try:
                topic, msg, retained = self.boite.get(timeout=5)
            except queue.Empty:
                raise SystemExit("Un agent ne répond pas")
            n = msg["source"]
            if topic.endswith("statut"):
                if msg["valeur"] == "offline" and n in actifs and not retained:
                    print(f"   LWT : {n} est hors ligne, on continue sans lui")
                    actifs.discard(n)
                    rep.pop(n, None)
            elif (topic.endswith(sorte) and n in actifs and msg.get("cycle") == cycle
                  and (k is None or msg["k"] == k)):
                rep[n] = (msg["valeur"], msg["w"]) if sorte == "need" else msg["valeur"]
        return rep