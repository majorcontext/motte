ALTER TABLE keys
    DROP CONSTRAINT keys_class_check,
    ADD CONSTRAINT keys_class_check CHECK (class IN ('enclave', 'file', 'agent', 'server'));
