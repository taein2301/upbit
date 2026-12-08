ALTER TABLE order_intents DROP CONSTRAINT order_intents_outcome_check;
ALTER TABLE order_intents ADD CHECK (outcome IN ('unknown', 'accepted', 'rejected', 'observed', 'blocked'));
