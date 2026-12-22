-- Add new lifecycle states in their own migration transaction so subsequent
-- migrations can safely reference them in indexes and constraints.
ALTER TYPE payment_status ADD VALUE IF NOT EXISTS 'CAPTURING';
ALTER TYPE payment_status ADD VALUE IF NOT EXISTS 'REFUNDING';
ALTER TYPE payment_status ADD VALUE IF NOT EXISTS 'VOIDED';
