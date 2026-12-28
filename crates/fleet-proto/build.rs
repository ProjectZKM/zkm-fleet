fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut build = tonic_build::configure()
        .btree_map([".fleet.model.v1"])
        .extern_path(".fleet.model.v1.Json", "crate::json::Json");
    for name in [
        "StringList",
        "RouterAccessPolicy",
        "RouterSubjectRevocation",
        "RouterAuthorization",
        "RouterAuthorizeRequest",
        "RouterAccessBinding",
        "RouterEnrollment",
        "RouterControl",
        "RouterMember",
        "RouterSyncRequest",
        "RouterSyncResponse",
        "Quota",
        "Allocation",
        "Usage",
        "Namespace",
        "Token",
        "App",
        "WorkloadTemplate",
        "Job",
        "CommandRecord",
        "NodeReport",
        "NodeHardware",
        "GpuDevice",
        "PodReport",
        "PodExit",
        "ProofRecord",
        "RuntimeExecutionIdentity",
        "PolicyActivationRequest",
        "PolicyStageRequest",
        "PolicyBudgetRequest",
        "PolicyCredentialRequest",
        "OpenShellLaunchPreparation",
        "RuntimeInstance",
        "RuntimeDeliveryOffer",
        "RuntimeDeliveryRecord",
        "RuntimeDeliveryAck",
        "JobReport",
        "CommandResult",
        "ScaleStatus",
        "AppDeployment",
        "ScaleRequest",
        "CreateNamespaceRequest",
        "AllocationRequest",
        "NamespaceSelector",
        "CreateTokenRequest",
        "RegisterAppRequest",
        "AppPolicy",
        "AppProof",
        "ScalePhase",
        "SubmitProofRequest",
        "ProofJobFilter",
        "NodeStatus",
        "AppAnchor",
        "FleetStatus",
        "PreemptionCandidate",
        "NodeCapacity",
        "NodePin",
        "PreemptionRequest",
        "PreemptionPlan",
    ] {
        build = build.type_attribute(
            format!(".fleet.model.v1.{name}"),
            "#[derive(serde::Serialize, serde::Deserialize)]",
        );
    }
    for name in [
        "PolicyActivationRequest",
        "PolicyStageRequest",
        "PolicyBudgetRequest",
        "PolicyCredentialRequest",
        "OpenShellLaunchPreparation",
        "RouterAccessPolicy",
        "RouterSubjectRevocation",
        "RouterAuthorization",
        "RouterAuthorizeRequest",
        "RouterAccessBinding",
        "RouterEnrollment",
        "RouterControl",
        "RouterMember",
        "RouterSyncRequest",
        "RouterSyncResponse",
        "Quota",
        "NodeReport",
        "NodeHardware",
        "GpuDevice",
        "PodReport",
        "PodExit",
        "ProofRecord",
        "RuntimeExecutionIdentity",
        "RuntimeInstance",
        "RuntimeDeliveryOffer",
        "RuntimeDeliveryRecord",
        "RuntimeDeliveryAck",
        "JobReport",
        "CommandResult",
        "ScaleRequest",
        "CreateTokenRequest",
        "NamespaceSelector",
        "RegisterAppRequest",
        "AppPolicy",
        "AppProof",
        "SubmitProofRequest",
        "PreemptionCandidate",
        "NodeCapacity",
        "PreemptionRequest",
    ] {
        build = build.type_attribute(
            format!(".fleet.model.v1.{name}"),
            "#[serde(deny_unknown_fields)]",
        );
    }
    for path in [
        "Namespace.quota",
        "Namespace.tag_quotas",
        "WorkloadTemplate.removed",
        "Job.logs_ready",
        "Job.purged",
        "CommandRecord.admitted",
        "NodeReport.batches",
        "NodeReport.apps",
        "NodeReport.jobs",
        "NodeReport.results",
        "NodeReport.runtime_capabilities",
        "NodeReport.runtime_instances",
        "NodeHardware.gpus",
        "RouterControl.capabilities",
        "CreateNamespaceRequest.quota",
        "AllocationRequest.restore",
        "CreateTokenRequest.label",
        "CreateTokenRequest.permissions",
        "AppProof.backends",
        "Token.permissions",
        "ProofJobFilter.active",
        "PreemptionRequest.pins",
        "PreemptionRequest.free",
        "PreemptionRequest.candidates",
    ] {
        build = build.field_attribute(format!(".fleet.model.v1.{path}"), "#[serde(default)]");
    }
    for path in ["ScaleStatus.refused", "RouterSubjectRevocation.application_only", "RouterSubjectRevocation.expires_at", "RouterSyncRequest.applied_authorization_revision", "RouterSyncResponse.authorization", "RouterSyncResponse.member", "RouterAuthorization.retired_policy_version", "RuntimeInstance.native_observation_base64", "NodeReport.hardware",
        "NodeReport.total_memory_bytes", "NodeReport.free_memory_bytes", "NodeReport.total_disk_bytes", "NodeReport.free_disk_bytes",
        "NodeReport.pods_full", "PodReport.error", "PodReport.exit", "PodReport.idle_since", "ProofRecord.program", "ProofRecord.ziren", "PodExit.code", "PodExit.finished_at"] {
        build = build.field_attribute(format!(".fleet.model.v1.{path}"), "#[serde(default, skip_serializing_if = \"Option::is_none\")]" );
    }
    for path in ["RouterControl.members", "RuntimeInstance.gpu_ids", "NodeReport.pods", "NodeReport.proof_records", "PodReport.env_once_keys"] {
        build = build.field_attribute(format!(".fleet.model.v1.{path}"), "#[serde(default, skip_serializing_if = \"Vec::is_empty\")]");
    }
    build = build
        .type_attribute(".fleet.model.v1.NodePin", "#[serde(transparent)]")
        .type_attribute(".fleet.model.v1.StringList", "#[serde(transparent)]")
        .type_attribute(
            ".fleet.model.v1.ScalePhase",
            "#[serde(rename_all = \"snake_case\")]",
        )
        .field_attribute(
            ".fleet.model.v1.Token.address",
            "#[serde(skip_serializing)]",
        )
        .field_attribute(
            ".fleet.model.v1.Token.token_hash",
            "#[serde(skip_serializing)]",
        )
        .field_attribute(
            ".fleet.model.v1.ScaleStatus.phase",
            "#[serde(with = \"crate::models::scale_phase\")]",
        );
    build
        .type_attribute(".fleet.v1.ArtifactRef", "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(".fleet.v1.ProofInputs", "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(".fleet.v1.ProofOutputs", "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .field_attribute(".fleet.v1.ProofOutputs.machine", "#[serde(default)]")
        .type_attribute(".fleet.v1.ProofFetch", "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(
            &["proto/stage/v1/stage.proto", "proto/fleet/v1/fleet.proto"],
            &["proto"],
        )?;
    Ok(())
}
