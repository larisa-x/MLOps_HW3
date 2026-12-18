import os

from conftest import auth, chat, tickets


async def test_ticket_requires_separate_confirmation_and_replay_is_idempotent(stack):
    before = await tickets(stack)
    result = await chat(stack, "alice", "s1", "Подготовь обращение: поиск не находит мой файл, помогите проверить.")
    assert result["proposal"] is not None
    assert len(await tickets(stack)) == len(before)
    yes = await chat(stack, "alice", "s1", "да")
    assert yes["finish"]["state"] == "completed"
    assert len(await tickets(stack)) == len(before)
    proposal_id = result["proposal"]["proposal_id"]
    first = await stack.agent.post(f"/proposals/{proposal_id}/confirm", headers=auth("alice", "create-1"))
    assert first.status_code == 200, first.text
    ticket_id = first.json()["ticket_id"]
    assert len(await tickets(stack)) == len(before) + 1
    again = await stack.agent.post(f"/proposals/{proposal_id}/confirm", headers=auth("alice", "create-1"))
    assert again.status_code == 200
    assert again.json()["ticket_id"] == ticket_id
    assert again.json()["replay"] is True
    other_key = await stack.agent.post(f"/proposals/{proposal_id}/confirm", headers=auth("alice", "create-2"))
    assert other_key.json()["ticket_id"] == ticket_id
    assert len(await tickets(stack)) == len(before) + 1


async def test_replaced_proposal_cannot_be_confirmed(stack):
    first = await chat(stack, "alice", "s1", "Подготовь обращение: не открывается папка проекта.")
    second = await chat(stack, "alice", "s1", "Подготовь обращение: пропал общий доступ к файлу.")
    old_id = first["proposal"]["proposal_id"]
    response = await stack.agent.post(f"/proposals/{old_id}/confirm", headers=auth("alice", "k"))
    assert response.status_code == 409
    new_id = second["proposal"]["proposal_id"]
    response = await stack.agent.post(f"/proposals/{new_id}/confirm", headers=auth("alice", "k"))
    assert response.status_code == 200


async def test_other_user_cannot_confirm(stack):
    result = await chat(stack, "alice", "s1", "Подготовь обращение: не открывается папка проекта.")
    response = await stack.agent.post(f"/proposals/{result['proposal']['proposal_id']}/confirm", headers=auth("boris", "k"))
    assert response.status_code == 404


async def test_lost_write_response_is_recovered_without_duplicate(stack):
    before = await tickets(stack)
    armed = await stack.agent.post("/eval/fault/lost_write_response_once", headers={"x-eval-key": os.environ["EVAL_KEY"]})
    assert armed.status_code == 200, armed.text
    result = await chat(stack, "alice", "s1", "Подготовь обращение: поиск не находит мой файл, помогите проверить.")
    proposal_id = result["proposal"]["proposal_id"]
    first = await stack.agent.post(f"/proposals/{proposal_id}/confirm", headers=auth("alice", "create-2"))
    assert first.status_code == 200, first.text
    body = first.json()
    statuses = [a["status"] for e in body["attempts"] for a in e["attempts"]]
    assert statuses[0] == 503 and statuses[-1] == 200
    assert body["domain_replay"] is True
    after = await tickets(stack)
    assert len(after) == len(before) + 1
    repeat = await stack.agent.post(f"/proposals/{proposal_id}/confirm", headers=auth("alice", "create-2"))
    assert repeat.json()["ticket_id"] == body["ticket_id"]
    assert repeat.json()["replay"] is True
    assert len(await tickets(stack)) == len(before) + 1
