import yaml
from policy_harness.plan import PlanGraph, PlanNode


def load_case(directory, name):
    return yaml.safe_load((directory / "cases" / f"{name}.yaml").read_text())


def fixed_graph(case, cards, target, revision=1):
    phases = {p["id"]: p for p in case["phases"]}
    checkpoints = case["verification_boundaries"]
    nodes = []
    for n in case["dag"]["nodes"]:
        if n.get("graph_revision", f"rev{revision}") != f"rev{revision}":
            continue
        name = phases[n["id"]]["capability"]
        capability = next(
            (
                c["capability_id"]
                for c in cards
                if c["capability_id"].split(".")[-1] == name
            ),
            name,
        )
        card = next((c for c in cards if c["capability_id"] == capability), {})
        params = {"target_id": target}
        if "destination_id" in card.get("parameter_schema", {}).get("properties", {}):
            params["destination_id"] = "shelf"
        nodes.append(
            PlanNode(
                n["id"],
                capability,
                "sim/" + n["id"] + "@1",
                params,
                tuple(n["depends_on"]),
                tuple(n.get("depends_on_one_of", [])),
                n["id"] in checkpoints["phases"],
                {"restore": "sim/holding@1", "retreat": "sim/empty_path_clear@1"}.get(
                    n["id"]
                ),
                n["composition"] == "S2_INTERNAL",
            )
        )
    terminal = checkpoints["terminal_success"]
    if terminal not in {n.id for n in nodes}:
        terminal = nodes[-1].id
    return PlanGraph(tuple(nodes), terminal, "sim/task_goal@1")
