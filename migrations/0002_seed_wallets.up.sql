INSERT INTO wallets (wallet_id, user_id, currency, balance, status)
VALUES ('wallet-happy-path', 'user-happy', 'MXN', 1000.00, 'ACTIVE')
ON CONFLICT (wallet_id) DO NOTHING;
