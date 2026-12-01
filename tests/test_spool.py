from labgw.spool import Spool


def fill(spool, start, n):
    for i in range(start, start + n):
        spool.append(i % 4, f"k{i}".encode(), f"value-{i}".encode() * 3, 1_000 + i)


def test_fifo_roundtrip(tmp_path):
    spool = Spool(tmp_path)
    assert spool.empty
    fill(spool, 0, 100)
    assert not spool.empty
    frames = spool.read(1000)
    assert [f[1] for f in frames] == [f"k{i}".encode() for i in range(100)]
    assert frames[7] == (3, b"k7", b"value-7" * 3, 1_007)
    assert spool.empty
    assert spool.read(10) == []


def test_reader_follows_writer_across_segments(tmp_path):
    spool = Spool(tmp_path, segment_bytes=512)
    seen = []
    for batch in range(20):
        fill(spool, batch * 10, 10)
        seen += spool.read(7)
    while frames := spool.read(50):
        seen += frames
    assert [f[3] for f in seen] == [1_000 + i for i in range(200)]
    assert spool.empty
    # Consumed segments are deleted; only the active one remains.
    assert len(list(tmp_path.glob("seg-*.log"))) == 1


def test_resume_after_restart(tmp_path):
    spool = Spool(tmp_path, segment_bytes=400)
    fill(spool, 0, 50)
    first = spool.read(20)
    spool.close()

    spool = Spool(tmp_path, segment_bytes=400)
    assert not spool.empty
    fill(spool, 50, 10)
    rest = []
    while frames := spool.read(16):
        rest += frames
    assert [f[3] for f in first + rest] == [1_000 + i for i in range(60)]
    assert spool.empty


def test_uncommitted_reads_are_replayed_after_crash(tmp_path):
    spool = Spool(tmp_path)
    fill(spool, 0, 30)
    spool.flush()
    assert len(spool.read(10)) == 10  # read but never committed

    restarted = Spool(tmp_path)
    assert len(restarted.read(100)) == 30  # at-least-once


def test_torn_tail_frame_is_ignored(tmp_path):
    spool = Spool(tmp_path)
    fill(spool, 0, 5)
    spool.close()
    seg = next(tmp_path.glob("seg-*.log"))
    seg.write_bytes(seg.read_bytes()[:-4])  # simulate a crash mid-write

    spool = Spool(tmp_path)
    fill(spool, 5, 3)
    got = []
    while frames := spool.read(10):
        got += frames
    assert [f[3] for f in got] == [1_000, 1_001, 1_002, 1_003, 1_005, 1_006, 1_007]
    assert spool.empty
