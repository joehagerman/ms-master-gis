CREATE OR REPLACE VIEW v_provenance_summary AS
SELECT table_name, table_type, row_count, grounding_tier, temporal_vintage, source_project
FROM catalog_provenance ORDER BY table_type, table_name;
