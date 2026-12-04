package output

import (
	"context"
	"database/sql"
	"encoding/json"
)

// LivePipelineDefinitionPredicate selects definitions that route live events.
const LivePipelineDefinitionPredicate = `state='active' AND rule_key NOT LIKE '` + hostedScheduledRulePrefix + `%'`

// EmptyLivePlanID identifies the same plan FreezeLivePlanTx would produce for
// an active project without live output targets.
func EmptyLivePlanID(tenant string, scope PipelineScope) string {
	return pipelinePlanID(PipelinePlan{TenantID: tenant, Scope: scope, Targets: []PipelineTarget{}})
}

type DirectLiveCheckpoint struct {
	Scope            PipelineScope
	Tenant           string
	PreviousSequence int64
	PreviousProof    string
	Sequence         int64
	Proof            string
}

// AdvanceDirectLiveCheckpointsTx publishes empty plans on previously owned
// cursors. The caller must hold all relevant project sessions and pass the same
// transaction that is committing the new native proofs and usage.
func (p *PGPipelineEffects) AdvanceDirectLiveCheckpointsTx(ctx context.Context, tx *sql.Tx, checkpoints []DirectLiveCheckpoint) error {
	if len(checkpoints) == 0 {
		return nil
	}
	type advance struct {
		Source           string `json:"source_id"`
		Project          string `json:"project_id"`
		Catalog          string `json:"catalog_id"`
		Stream           string `json:"stream_id"`
		Tenant           string `json:"tenant_id"`
		PreviousSequence int64  `json:"previous_sequence"`
		PreviousProof    string `json:"previous_proof"`
		Sequence         int64  `json:"sequence"`
		Proof            string `json:"proof"`
	}
	input := make([]advance, 0, len(checkpoints))
	for _, c := range checkpoints {
		if !c.Scope.valid() || !pipelineID(c.Tenant) || c.PreviousSequence < 0 ||
			c.PreviousSequence == 0 && c.PreviousProof != "" || c.PreviousSequence > 0 && !pipelineHash(c.PreviousProof) ||
			c.Sequence <= 0 || c.Sequence-1 != c.PreviousSequence || !pipelineHash(c.Proof) {
			return ErrPipelineConflict
		}
		input = append(input, advance{
			Source: c.Scope.SourceID, Project: c.Scope.ProjectID, Catalog: c.Scope.CatalogID, Stream: c.Scope.StreamID, Tenant: c.Tenant,
			PreviousSequence: c.PreviousSequence, PreviousProof: c.PreviousProof, Sequence: c.Sequence, Proof: c.Proof,
		})
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `
UPDATE pipeline_effect_streams s SET sequence=i.sequence,proof_sha=i.proof
FROM json_to_recordset($1::json) AS i(source_id text,project_id text,catalog_id text,stream_id text,tenant_id text,
 previous_sequence bigint,previous_proof text,sequence bigint,proof text)
WHERE (s.source_id,s.project_id,s.catalog_id,s.stream_id,s.tenant_id)=(i.source_id,i.project_id,i.catalog_id,i.stream_id,i.tenant_id)
 AND s.sequence=i.previous_sequence AND s.proof_sha=i.previous_proof
 AND NOT EXISTS (SELECT 1 FROM pipeline_effect_definitions d WHERE d.project_id=i.project_id AND d.tenant_id=i.tenant_id AND `+LivePipelineDefinitionPredicate+`)
 AND NOT EXISTS (SELECT 1 FROM pipeline_effect_reservations r
  WHERE (r.source_id,r.project_id,r.catalog_id,r.stream_id)=(i.source_id,i.project_id,i.catalog_id,i.stream_id))`, string(raw))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != int64(len(checkpoints)) {
		return ErrPipelineConflict
	}
	return err
}
