package inmemory

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	ucwallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

// WalletRepository es una implementación in-memory que imita SELECT ... FOR UPDATE mediante un lock global.
type WalletRepository struct {
	mu          sync.Mutex
	wallets     map[domain.WalletID]*domain.Wallet
	movements   map[string]*domain.Movement
	idempotency map[domain.WalletID]map[string]struct{}
	outbox      map[string]ucwallet.OutboxEvent
}

type walletTx struct {
	repo *walletTxRepository
}

func (t *walletTx) Wallets() ucwallet.WalletStore {
	return t.repo
}

func (t *walletTx) Movements() ucwallet.MovementWriter {
	return t.repo
}

func (t *walletTx) Outbox() ucwallet.OutboxWriter {
	return t.repo
}

type walletTxRepository struct {
	wallets     map[domain.WalletID]*domain.Wallet
	movements   map[string]*domain.Movement
	idempotency map[domain.WalletID]map[string]struct{}
	outbox      map[string]ucwallet.OutboxEvent
}

// Do ejecuta operaciones dentro de una sección crítica para simular transacciones.
func (r *WalletRepository) Do(ctx context.Context, fn func(tx ucwallet.Tx) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	txRepo := &walletTxRepository{
		wallets:     cloneWallets(r.wallets),
		movements:   cloneMovements(r.movements),
		idempotency: cloneWalletIdempotency(r.idempotency),
		outbox:      cloneWalletOutbox(r.outbox),
	}
	if err := fn(&walletTx{repo: txRepo}); err != nil {
		return err
	}

	r.wallets = txRepo.wallets
	r.movements = txRepo.movements
	r.idempotency = txRepo.idempotency
	r.outbox = txRepo.outbox

	return nil
}

func NewWalletRepository() *WalletRepository {
	return &WalletRepository{
		wallets:     make(map[domain.WalletID]*domain.Wallet),
		movements:   make(map[string]*domain.Movement),
		idempotency: make(map[domain.WalletID]map[string]struct{}),
		outbox:      make(map[string]ucwallet.OutboxEvent),
	}
}

// GetForUpdate devuelve una copia de la wallet y garantiza exclusión mutua vía RunInTx.
func (r *WalletRepository) GetForUpdate(_ context.Context, id domain.WalletID) (*domain.Wallet, error) {
	w, ok := r.wallets[id]
	if !ok {
		return nil, fmt.Errorf("wallet not found: %s", id)
	}

	cp := *w

	return &cp, nil
}

// UpdateBalance actualiza el saldo y marca updated_at.
func (r *WalletRepository) UpdateBalance(_ context.Context, id domain.WalletID, newBalanceMinor int64) error {
	w, ok := r.wallets[id]
	if !ok {
		return fmt.Errorf("wallet not found: %s", id)
	}

	w.BalanceMinor = newBalanceMinor
	w.UpdatedAt = time.Now().UTC()

	return nil
}

// InsertMovement guarda el movimiento respetando la idempotencia por (wallet_id, idempotency_key).
func (r *WalletRepository) InsertMovement(_ context.Context, m *domain.Movement) error {
	if _, ok := r.wallets[m.WalletID]; !ok {
		return fmt.Errorf("wallet not found: %s", m.WalletID)
	}
	if m.IdempotencyKey != "" {
		keys := r.idempotency[m.WalletID]
		if keys == nil {
			keys = make(map[string]struct{})
			r.idempotency[m.WalletID] = keys
		}
		if _, exists := keys[m.IdempotencyKey]; exists {
			return ucwallet.ErrDuplicateMovement
		}
		keys[m.IdempotencyKey] = struct{}{}
	}

	cp := *m
	cp.CreatedAt = time.Now().UTC()
	r.movements[m.ID] = &cp

	return nil
}

func (t *walletTxRepository) GetForUpdate(_ context.Context, id domain.WalletID) (*domain.Wallet, error) {
	w, ok := t.wallets[id]
	if !ok {
		return nil, fmt.Errorf("wallet not found: %s", id)
	}

	cp := *w

	return &cp, nil
}

func (t *walletTxRepository) UpdateBalance(_ context.Context, id domain.WalletID, newBalanceMinor int64) error {
	w, ok := t.wallets[id]
	if !ok {
		return fmt.Errorf("wallet not found: %s", id)
	}

	w.BalanceMinor = newBalanceMinor
	w.UpdatedAt = time.Now().UTC()

	return nil
}

func (t *walletTxRepository) InsertMovement(_ context.Context, m *domain.Movement) error {
	if _, ok := t.wallets[m.WalletID]; !ok {
		return fmt.Errorf("wallet not found: %s", m.WalletID)
	}

	if m.IdempotencyKey != "" {
		keys := t.idempotency[m.WalletID]
		if keys == nil {
			keys = make(map[string]struct{})
			t.idempotency[m.WalletID] = keys
		}

		if _, exists := keys[m.IdempotencyKey]; exists {
			return ucwallet.ErrDuplicateMovement
		}

		keys[m.IdempotencyKey] = struct{}{}
	}

	cp := *m
	cp.CreatedAt = time.Now().UTC()
	t.movements[m.ID] = &cp

	return nil
}

func (t *walletTxRepository) CreateOutboxEvent(_ context.Context, event ucwallet.OutboxEvent) error {
	cp := event
	t.outbox[event.EventID] = cp

	return nil
}

func cloneWallets(src map[domain.WalletID]*domain.Wallet) map[domain.WalletID]*domain.Wallet {
	dst := make(map[domain.WalletID]*domain.Wallet, len(src))

	for id, wallet := range src {
		cp := *wallet
		dst[id] = &cp
	}

	return dst
}

func cloneMovements(src map[string]*domain.Movement) map[string]*domain.Movement {
	dst := make(map[string]*domain.Movement, len(src))

	for id, movement := range src {
		cp := *movement
		dst[id] = &cp
	}

	return dst
}

func cloneWalletIdempotency(src map[domain.WalletID]map[string]struct{}) map[domain.WalletID]map[string]struct{} {
	dst := make(map[domain.WalletID]map[string]struct{}, len(src))

	for walletID, keys := range src {
		cp := make(map[string]struct{}, len(keys))
		for key := range keys {
			cp[key] = struct{}{}
		}

		dst[walletID] = cp
	}

	return dst
}

func cloneWalletOutbox(src map[string]ucwallet.OutboxEvent) map[string]ucwallet.OutboxEvent {
	dst := make(map[string]ucwallet.OutboxEvent, len(src))

	for id, event := range src {
		cp := event
		dst[id] = cp
	}

	return dst
}
