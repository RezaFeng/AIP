from app.core.enums.run import RunState, TaskItemStatus
from app.schemas.task_list import reconcile_task_list_for_terminal_state


def test_completed_converges_in_progress_and_pending_while_preserving_skipped() -> None:
    snapshot = {
        "version": 1,
        "revision": 3,
        "items": [
            {"id": "1", "title": "步骤一", "status": TaskItemStatus.COMPLETED.value},
            {"id": "2", "title": "步骤二", "status": TaskItemStatus.IN_PROGRESS.value},
            {"id": "3", "title": "步骤三", "status": TaskItemStatus.SKIPPED.value},
            {"id": "4", "title": "步骤四", "status": TaskItemStatus.PENDING.value},
        ],
    }
    updated, changed = reconcile_task_list_for_terminal_state(snapshot, RunState.COMPLETED)
    assert changed is True
    assert [item["status"] for item in updated["items"]] == [
        TaskItemStatus.COMPLETED.value,
        TaskItemStatus.COMPLETED.value,
        TaskItemStatus.SKIPPED.value,
        TaskItemStatus.COMPLETED.value,
    ]


def test_failed_and_timed_out_mark_first_pending_when_no_in_progress() -> None:
    snapshot = {
        "version": 1,
        "revision": 2,
        "items": [
            {"id": "1", "title": "已完成", "status": TaskItemStatus.COMPLETED.value},
            {"id": "2", "title": "未开始一", "status": TaskItemStatus.PENDING.value},
            {"id": "3", "title": "未开始二", "status": TaskItemStatus.PENDING.value},
        ],
    }
    for terminal in (RunState.FAILED, RunState.TIMED_OUT):
        updated, changed = reconcile_task_list_for_terminal_state(snapshot, terminal)
        assert changed is True
        assert [item["status"] for item in updated["items"]] == [
            TaskItemStatus.COMPLETED.value,
            TaskItemStatus.FAILED.value,
            TaskItemStatus.PENDING.value,
        ]


def test_cancelled_marks_in_progress_skipped_and_keeps_pending() -> None:
    snapshot = {
        "version": 1,
        "revision": 2,
        "items": [
            {"id": "1", "title": "执行中", "status": TaskItemStatus.IN_PROGRESS.value},
            {"id": "2", "title": "待执行", "status": TaskItemStatus.PENDING.value},
        ],
    }
    updated, changed = reconcile_task_list_for_terminal_state(snapshot, RunState.CANCELLED)
    assert changed is True
    assert [item["status"] for item in updated["items"]] == [
        TaskItemStatus.SKIPPED.value,
        TaskItemStatus.PENDING.value,
    ]
