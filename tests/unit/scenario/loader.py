import yaml
from policy_harness.plan import PlanGraph, PlanNode

EFFECTS = {
    "locate_candidates": "sim/located@1",
    "move_unloaded": "sim/clear@1",
    "acquire_object": "sim/held@1",
    "move_payload": "sim/carried@1",
    "stage_for_next_use": "sim/staged@1",
    "release_to_support": "sim/supported@1",
}


def load_case(directory, case):
    return yaml.safe_load((directory / "cases" / f"{case}.yaml").read_bytes())


def graph(case, cards, target, revision=1):
    phases = {p["id"]: p for p in case["phases"]}
    nodes = []
    for row in case["dag"]["nodes"]:
        if row.get("graph_revision", "rev1") != f"rev{revision}":
            continue
        name = phases[row["phase"]]["capability"]
        if row["composition"] == "S2_INTERNAL":
            nodes.append(
                PlanNode(
                    row["id"], "", {}, "core/reconciled@1", tuple(row["depends_on"])
                )
            )
            continue
        card = next(
            c for c in cards.values() if c["capability_id"].split(".")[-1] == name
        )
        params = {"target_id": target}
        if "destination_id" in card["parameter_schema"]["required"]:
            params["destination_id"] = "shelf"
        nodes.append(
            PlanNode(
                row["id"],
                card["capability_id"],
                params,
                EFFECTS.get(name, "sim/supported@1"),
                tuple(row["depends_on"]),
                tuple(row.get("depends_on_one_of", [])),
                {"retreat": "core/empty_hand@1", "restore": "core/holding@1"}.get(
                    row["id"], ""
                ),
                ("core/path_clear@1",) if row["id"] == "retreat" else (),
            )
        )
    return PlanGraph(tuple(nodes), nodes[-1].id)
