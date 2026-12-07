from policy_harness.modules.recovery import (
    Attestation,
    AttestationVerifier,
    RecoveryHandle,
)


class Plugin:
    def configure(self, builder):
        s0 = builder.rig.s0
        builder.bindings.provide(
            Attestation,
            AttestationVerifier(
                {(s0.body_ref["body_id"], "s0.local"): s0.signer.public_key()}
            ),
        )

    def connected(self, rig, handles):
        rig.recovery = handles.require(RecoveryHandle)


def plugin():
    return Plugin()
