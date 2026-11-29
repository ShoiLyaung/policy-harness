def records(events, kind):
    return [event["data"] for event in events if event["kind"] == kind]


def project(event):
    """Translate a recorded Core transition to the corresponding adapter observation."""
    kind, data = event["kind"], event["data"]
    if kind == "budget_exhausted":
        value = {"同条件": "已耗尽" if data["used"] >= data["limit"] else "可用"}
    elif kind == "dispatch_denied":
        value = {"同条件新调用": "未派发"} if data.get("condition") else {}
    elif kind == "condition_changed":
        value = {
            "工况": "变化已核实"
            if data["ref"] and data["previous"] != data["current"]
            else "未核实"
        }
    elif kind == "rearm_authorized":
        value = {
            "入口": "变化条件已对账"
            if data["changed"] and data["prior_invocation"]
            else "同条件重试"
        }
    elif kind == "intent_confirmed":
        value = {"意图状态": "已确认" if data["ref"] else "未知"}
    elif kind == "resync_resumed":
        value = {"恢复状态": "允许新修订派发" if data["revision"] > 1 else "仍隔离"}
    elif kind == "resource_quarantined":
        value = {"处置": "仍隔离"} if data["fault_record_ref"] else {}
    elif kind == "resource_cleared":
        value = (
            {"依据": "匹配原故障和资源的 S0 恢复凭据"}
            if data["record_ref"] and data["fault_record_ref"]
            else {}
        )
    else:
        value = data
    return event["cursor"], value
