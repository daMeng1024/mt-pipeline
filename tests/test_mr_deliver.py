from mt_pipeline.mr_deliver import zentao_note_delivered

ZT_CMD = "bash mr-create.sh --repo /r --title t --zentao task-1 --zentao-note-file /n.txt"
NO_ZT_CMD = "bash mr-create.sh --repo /r --title t"


def _run(status, command, stage="deliver"):
    return {"stage": stage, "status": status, "command": command}


def test_failed_deliver_with_zentao_not_counted():
    # 交付被 git diff --check 拦截失败：备注没写入，不能算写过
    runs = [_run("SUCCESS", NO_ZT_CMD), _run("FAILED", ZT_CMD)]
    assert zentao_note_delivered(runs) is False


def test_success_deliver_with_zentao_counted():
    assert zentao_note_delivered([_run("SUCCESS", ZT_CMD)]) is True


def test_dry_run_and_other_stage_not_counted():
    runs = [
        _run("SUCCESS", ZT_CMD + " --dry-run"),
        _run("SUCCESS", ZT_CMD, stage="draft_mr"),
        _run("SUCCESS", "bash mr-create.sh --zentao-note-file /n.txt"),
    ]
    assert zentao_note_delivered(runs) is False


def test_empty():
    assert zentao_note_delivered([]) is False
    assert zentao_note_delivered(None) is False
