from tcp_sim import Sim


def setup(algo):
    s = Sim(algo)
    sent = []
    s.enqueue = sent.append                      # chỉ ghi lại gói được gửi
    s.una, s.nxt, s.high, s.cwnd = 20, 30, 30, 10.0
    return s, sent


def test_reno():
    s, sent = setup("reno")
    for _ in range(3):
        s.on_ack(20)
    assert (s.ssthresh, s.cwnd, sent) == (5, 8, [20])
    for _ in range(6):
        s.on_ack(20)
    assert (s.cwnd, sent) == (14, [20, 30, 31, 32, 33])
    s.on_ack(30)
    assert s.cwnd == 5 and sent[-1] == 34


def test_tahoe():
    s, sent = setup("tahoe")
    for _ in range(9):
        s.on_ack(20)
    assert (s.ssthresh, s.cwnd, sent) == (5, 1, [20])
    s.on_ack(30)
    assert (s.cwnd, sent) == (2, [20, 30, 31])


def test_repeated_timeout():
    s, _ = setup("reno")
    s.timeout(s.timer_id)
    first = s.ssthresh
    s.timeout(s.timer_id)
    assert first == 5 and s.ssthresh == 5


if __name__ == "__main__":
    test_reno(); test_tahoe(); test_repeated_timeout()
    print("Tất cả kiểm thử đạt")
