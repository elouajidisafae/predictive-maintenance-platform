-- Executed inside the export transaction on the original empty tables.
-- Never guess a threshold or scope for a previously populated table.
LOCK TABLE public.classification_tuning IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.classification_tuning) THEN
        RAISE EXCEPTION 'Review existing classification_tuning rows before migration';
    END IF;
END $$;
ALTER TABLE public.classification_benchmarks ALTER COLUMN experiment_date DROP NOT NULL;
ALTER TABLE public.classification_tuning
    ALTER COLUMN experiment_date DROP NOT NULL,
    ADD COLUMN evaluation_scope text NOT NULL,
    ADD COLUMN threshold double precision NOT NULL,
    ADD COLUMN accuracy double precision,
    ADD COLUMN precision double precision,
    ADD COLUMN recall double precision,
    ADD COLUMN f1_score double precision,
    ADD COLUMN auc double precision,
    ADD COLUMN tn bigint,
    ADD COLUMN fp bigint,
    ADD COLUMN fn bigint,
    ADD COLUMN tp bigint,
    DROP CONSTRAINT classification_tuning_pkey;
ALTER TABLE public.classification_tuning
    ADD PRIMARY KEY (experiment_id, dataset, trial_id, threshold, evaluation_scope);
