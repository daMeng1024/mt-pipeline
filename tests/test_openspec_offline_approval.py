"""临时库模拟版本切换与单次领取，验证离线方案，不挂接真实审批或启动编码。"""
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest


@pytest.fixture
def store(tmp_path):
    db = tmp_path / "offline.db"
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("CREATE TABLE draft (instance TEXT PRIMARY KEY, version INTEGER, state TEXT, base TEXT)")
        for instance in ("19094-a", "19094-b"):
            conn.execute("INSERT INTO draft VALUES (?, 1, 'pending', 'base')", (instance,))
            (tmp_path / instance).mkdir()
            (tmp_path / instance / "1").write_text(instance)
    return db


def read(db, instance):
    with closing(sqlite3.connect(db)) as conn:
        version, state = conn.execute("SELECT version,state FROM draft WHERE instance=?", (instance,)).fetchone()
        return version, state, (db.parent / instance / str(version)).read_text()


def revise(db, version, stop=None):
    # 只有数据库当前指针可见。中断留下的孤立文件不允许通过扫描最新文件恢复。
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        current = conn.execute("SELECT version,state FROM draft WHERE instance='19094-a'").fetchone()
        if current != (version, "pending"):
            raise ValueError("旧稿或已批准")
        root = db.parent / "19094-a"
        temp = root / "draft.tmp"
        temp.write_text(f"修改稿 {version + 1}")
        if stop == "writing":
            raise InterruptedError
        temp.replace(root / str(version + 1))
        if stop == "published":
            raise InterruptedError
        changed = conn.execute("UPDATE draft SET version=version+1 WHERE instance='19094-a' "
                               "AND version=? AND state='pending'", (version,))
        assert changed.rowcount == 1
        if stop == "switching":
            raise InterruptedError


def transition(db, instance, version, before, after, base="base"):
    # 绑定实例、显示版本和基线。审批成功先留待领取状态，进程退出后仍可恢复。
    with closing(sqlite3.connect(db)) as conn, conn:
        return conn.execute("UPDATE draft SET state=? WHERE instance=? AND version=? AND state=? AND base=?",
                            (after, instance, version, before, base)).rowcount


@pytest.mark.parametrize("stop", ["writing", "published", "switching"])
def test_interrupted_revision(store, stop):
    with pytest.raises(InterruptedError):
        revise(store, 1, stop)
    assert read(store, "19094-a") == (1, "pending", "19094-a")
    revise(store, 1)
    assert read(store, "19094-a") == (2, "pending", "修改稿 2")
    assert read(store, "19094-b") == (1, "pending", "19094-b")


def test_two_revisions_double_approval_and_resume(store):
    revise(store, 1)
    assert read(store, "19094-a") == (2, "pending", "修改稿 2")
    revise(store, 2)
    with pytest.raises(ValueError, match="旧稿"):
        revise(store, 2)
    for instance, version in [("19094-a", 2), ("19094-b", 3)]:
        assert not transition(store, instance, version, "pending", "ready")
    for state in ["unanswered", "failed"]:
        assert transition(store, "19094-a", 3, "pending", state)
        assert not transition(store, "19094-a", 3, "pending", "ready")
        assert transition(store, "19094-a", 3, state, "pending")
    barrier = Barrier(2)

    def approve():
        barrier.wait(timeout=5)
        return transition(store, "19094-a", 3, "pending", "ready")

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(approve) for _ in range(2)]
        assert sorted(f.result() for f in futures) == [0, 1]
    # 模拟批准后、启动前退出。新连接只允许按原基线领取一次。
    assert read(store, "19094-a") == (3, "ready", "修改稿 3")
    assert not transition(store, "19094-a", 3, "ready", "claimed", base="moved")
    assert transition(store, "19094-a", 3, "ready", "claimed")
    assert not transition(store, "19094-a", 3, "ready", "claimed")
    assert read(store, "19094-b") == (1, "pending", "19094-b")
