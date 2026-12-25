import heapq
import itertools
import random
import statistics
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

DEFAULT = dict(rate=1e6, rtt=0.1, queue=10, ssthresh=64, rwnd=100,
               loss=0.0, duration=30.0, seed=1, reno_guard=False, jitter=0.0)
MSS_BITS = 8000


class Sim:
    def __init__(self, algo, **kw):
        c = {**DEFAULT, **kw}
        self.algo, self.c = algo, c
        self.tx = MSS_BITS / c["rate"]          # thời gian phát 1 gói
        self.one_way = c["rtt"] / 2
        self.rng = random.Random(c["seed"])
        self.events, self.tick = [], itertools.count()
        self.now = 0.0
        # bên gửi
        self.cwnd, self.ssthresh = 1.0, float(c["ssthresh"])
        self.una = self.nxt = self.high = 0     # high: số thứ tự mới đầu tiên
        self.dup, self.in_fr, self.recover = 0, False, -1
        self.srtt = self.rttvar = None
        self.rto, self.timer_id = 1.0, 0
        self.sample = None                      # (seq, thời điểm gửi)
        self.to_seq, self.to_recover = -1, -1  # trạng thái sau timeout
        self.log_ev = []                        # vết: (thời điểm, sự kiện, gói)
        # hàng đợi và bên nhận
        self.q, self.busy = [], False
        self.rcv_next, self.buffer = 0, set()
        # số liệu
        self.trace, self.qtrace = [], []
        self.stat = dict(sent=0, retx=0, drops=0, rand=0, timeouts=0, fast=0)

    def at(self, delay, fn, *args):
        heapq.heappush(self.events, (self.now + delay, next(self.tick), fn, args))

    # ---------- bên gửi ----------
    def send(self, seq):
        self.stat["sent"] += 1
        if seq < self.high:
            self.stat["retx"] += 1
            if self.sample and self.sample[0] == seq:
                self.sample = None              # thuật toán Karn
        else:
            self.high = seq + 1
            if self.sample is None:
                self.sample = (seq, self.now)
        self.enqueue(seq)

    def fill_window(self):
        window = int(min(self.cwnd, self.c["rwnd"]))
        while self.nxt < self.una + window:
            self.send(self.nxt)
            self.nxt += 1

    def restart_timer(self):
        self.timer_id += 1
        self.at(self.rto, self.timeout, self.timer_id)

    def update_rto(self, r):                    # RFC 6298
        if self.srtt is None:
            self.srtt, self.rttvar = r, r / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - r)
            self.srtt = 0.875 * self.srtt + 0.125 * r
        self.rto = max(1.0, self.srtt + 4 * self.rttvar)

    def on_ack(self, ack):
        if ack > self.una:                      # ACK mới
            if self.sample and ack > self.sample[0]:
                self.update_rto(self.now - self.sample[1])
                self.sample = None
            acked = ack - self.una
            self.una = ack
            self.nxt = max(self.nxt, ack)
            self.dup = 0
            if self.in_fr:                      # Reno: thoát fast recovery
                self.cwnd, self.in_fr = self.ssthresh, False
            elif self.cwnd < self.ssthresh:
                self.cwnd += min(acked, 1)      # slow start
            else:
                self.cwnd += 1 / self.cwnd      # congestion avoidance
            self.restart_timer()
        elif ack == self.una:                   # ACK trùng
            self.dup += 1
            if self.in_fr:
                self.cwnd += 1                  # window inflation
            elif self.dup == 3 and self.una > self.to_recover and (self.una > self.recover or (
                    self.algo == "reno" and not self.c["reno_guard"])):
                self.stat["fast"] += 1
                self.log_ev.append((self.now, "FR", self.una))
                self.recover = self.high - 1
                flight = self.nxt - self.una
                self.ssthresh = max(flight / 2, 2)
                if self.algo == "reno":
                    self.send(self.una)         # fast retransmit
                    self.cwnd, self.in_fr = self.ssthresh + 3, True
                else:                           # Tahoe
                    self.cwnd, self.nxt = 1.0, self.una
                self.restart_timer()
        self.log()
        self.fill_window()

    def timeout(self, tid):
        if tid != self.timer_id:
            return                              # bộ định thời đã bị thay
        self.stat["timeouts"] += 1
        self.log_ev.append((self.now, "TIMEOUT", self.una))
        if self.una != self.to_seq:             # RFC 5681: lặp lại thì giữ nguyên
            self.ssthresh = max((self.nxt - self.una) / 2, 2)
        self.to_seq, self.to_recover = self.una, self.high - 1
        self.cwnd, self.dup, self.in_fr = 1.0, 0, False
        self.recover = self.high - 1
        self.nxt, self.sample = self.una, None
        self.rto = min(self.rto * 2, 60)        # exponential backoff
        self.log()
        self.fill_window()
        self.restart_timer()

    def log(self):
        self.trace.append((self.now, self.cwnd, self.ssthresh))

    # ---------- đường truyền ----------
    def enqueue(self, seq):
        if self.rng.random() < self.c["loss"]:
            self.stat["rand"] += 1
            return
        if len(self.q) >= self.c["queue"]:
            self.stat["drops"] += 1
            self.log_ev.append((self.now, "DROP", seq))
            return
        self.q.append(seq)
        self.qtrace.append((self.now, len(self.q)))
        if not self.busy:
            self.serve()

    def serve(self):
        if not self.q:
            self.busy = False
            return
        self.busy = True
        seq = self.q.pop(0)
        self.qtrace.append((self.now, len(self.q)))
        j = self.c["jitter"]                    # dao động thời gian phát
        tx = self.tx * (1 + self.rng.uniform(-j, j)) if j else self.tx
        self.at(tx + self.one_way, self.receive, seq)
        self.at(tx, self.serve)

    # ---------- bên nhận: ACK tích lũy ----------
    def receive(self, seq):
        if seq >= self.rcv_next:
            self.buffer.add(seq)
        while self.rcv_next in self.buffer:
            self.buffer.remove(self.rcv_next)
            self.rcv_next += 1
        self.at(self.one_way, self.on_ack, self.rcv_next)

    def run(self):
        self.log()
        self.fill_window()
        self.restart_timer()
        while self.events:
            t, _, fn, args = heapq.heappop(self.events)
            if t > self.c["duration"]:
                break
            self.now = t
            fn(*args)
        goodput = self.rcv_next * MSS_BITS / self.c["duration"]
        return {**self.stat, "goodput": goodput / 1e6,
                "util": 100 * goodput / self.c["rate"]}


def average(algo, runs=20, **kw):
    """Trung bình và độ lệch chuẩn (goodput_sd) qua nhiều seed."""
    kw.setdefault("jitter", 0.1)
    res = [Sim(algo, seed=i, **kw).run() for i in range(runs)]
    out = {k: sum(r[k] for r in res) / runs for k in res[0]}
    out["goodput_sd"] = statistics.stdev(r["goodput"] for r in res)
    return out


def plot_traces():
    for algo in ("tahoe", "reno"):
        s = Sim(algo)
        r = s.run()
        print(algo, {k: round(v, 3) for k, v in r.items()})
        fig, (a, b) = plt.subplots(2, 1, figsize=(10, 6), sharex=True)
        t, w, th = zip(*s.trace)
        a.step(t, w, where="post", label="cwnd")
        a.step(t, th, where="post", ls="--", label="ssthresh")
        a.set_title(f"TCP {algo.capitalize()}")
        a.set_ylabel("gói")
        a.legend()
        b.step(*zip(*s.qtrace), where="post")
        b.set_ylabel("hàng đợi (gói)")
        b.set_xlabel("thời gian (s)")
        fig.savefig(f"{algo}.png", dpi=150, bbox_inches="tight")
        plt.close(fig)


def sweep(ax, label, key, values, **kw):
    print(f"\n== {key} ==")
    rows = {a: [average(a, **{**kw, key: v}) for v in values] for a in ("tahoe", "reno")}
    for i, v in enumerate(values):
        for a in rows:
            r = rows[a][i]
            print(v, a, "gp=%.3f sd=%.3f retx=%.1f TO=%.1f FR=%.1f drop=%.1f" % tuple(
                r[k] for k in ("goodput", "goodput_sd", "retx", "timeouts", "fast", "drops")))
    x = range(len(values))
    for a, marker in (("tahoe", "o"), ("reno", "s")):
        ax.errorbar(x, [r["goodput"] for r in rows[a]], marker=marker, capsize=3,
                    yerr=[r["goodput_sd"] for r in rows[a]], label=a.capitalize())
    ax.set_xticks(list(x), [str(v) for v in values])
    ax.set_xlabel(label)
    ax.set_ylabel("goodput (Mbps)")
    ax.set_ylim(0, 1.05)
    ax.grid(alpha=0.3)
    ax.legend()


def main():
    plot_traces()
    fig, ax = plt.subplots(2, 2, figsize=(11, 8))
    sweep(ax[0][0], "hàng đợi (gói)", "queue", [3, 5, 10, 20, 40])
    sweep(ax[0][1], "RTT (s)", "rtt", [0.02, 0.05, 0.1, 0.2, 0.4])
    sweep(ax[1][0], "ssthresh ban đầu (gói)", "ssthresh", [4, 8, 16, 32, 64])
    sweep(ax[1][1], "xác suất mất p", "loss", [0, 0.001, 0.005, 0.01, 0.02, 0.05], queue=20)
    fig.tight_layout()
    fig.savefig("sosanh.png", dpi=150)
    print("\n== recover ==")
    for kw in ({}, {"queue": 20}, {"rtt": 0.2}, {"rtt": 0.4}, {"loss": 0.01, "queue": 20}):
        for g in (False, True):
            r = average("reno", reno_guard=g, **kw)
            print(kw, g, round(r["goodput"], 3), round(r["timeouts"], 1))


if __name__ == "__main__":
    main()
