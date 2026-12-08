// Package seed populates ~20 customers / ~40 orders / invoices / shipments
// of messy paper-company demo data from a fixed PRNG seed, so every fresh
// database looks the same. The mess is intentional and gives downstream data
// quality checks something to find: missing cities, a rogue USD invoice, ~15%
// of orders with no invoice, a quantity that trips the SOAP W4711 warning.
package seed

import (
	"context"
	"fmt"
	"math/rand"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

var customerNames = []string{
	"Nordpapier GmbH", "Rhein Packaging AG", "Bavaria Box & Carton",
	"Alpen Cardboard Co.", "Hansa Paper Trading", "Blauer Engel Recycling Paper",
	"Berlin Office Supplies KG", "Donau Verpackungen", "Schwarzwald Kraft Paper",
	"Ruhrgebiet Industrial Packaging", "Saxony Fine Papers", "Lubeck Maritime Crates",
	"Frankfurt Bürobedarf", "Munich Print & Paper", "Köln Karton Union",
	"Elbe Wellpappe GmbH", "Stuttgart Stationery Supply", "Dresden Fiberboard Works",
	"Hamburg Hafen Logistik Paper Div.", "Leipzig Envelope Factory",
}

var materials = []string{
	"A4-80G-WHT", "A4-100G-RCY", "A3-120G-WHT", "KRAFT-ROLL-90CM",
	"CORRUGATED-BOX-M", "ENVELOPE-C5-WHT", "THERMAL-ROLL-57MM", "A4-80G-YEL",
}

var cities = []string{"Berlin", "Hamburg", "Munich", "Cologne", "Frankfurt", "", "Leipzig", ""}

// currencies is weighted 3:1 EUR:USD, producing the odd rogue USD invoice.
var currencies = []string{"EUR", "EUR", "EUR", "USD"}

var orderStatuses = []string{"NEW", "CONFIRMED", "SHIPPED", "CANCELLED"}

var notesPool = []string{"", "VIP - handle with care", "duplicate of K100003??", ""}

var quantities = []int{10, 50, 100, 500, 1000, 12000} // 12000 trips SOAP W4711 warning

type customerSeed struct {
	id   string
	name string
}

// SeedIfEmpty populates demo data only if the customers table is empty.
// Returns true if seeding happened.
func SeedIfEmpty(ctx context.Context, pool *pgxpool.Pool) (bool, error) {
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM customers`).Scan(&count); err != nil {
		return false, err
	}
	if count > 0 {
		return false, nil
	}

	rng := rand.New(rand.NewSource(42)) // fixed seed: reproducible data (UUIDs still vary per run)

	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	customers := make([]customerSeed, 0, len(customerNames))
	for i, name := range customerNames {
		id := uuid.NewString()
		kunnr := fmt.Sprintf("K%d", 100000+i)
		city := pick(rng, cities)
		country := "DE"
		if rng.Float64() <= 0.1 {
			country = "AT"
		}
		creditLimit := pick(rng, []float64{5000, 10000, 25000, 0})
		notes := pick(rng, notesPool)
		var cityVal any
		if city == "" {
			cityVal = nil
		} else {
			cityVal = city
		}
		_, err := tx.Exec(ctx,
			`INSERT INTO customers (id, kunnr, name, city, country, credit_limit, notes, created_at)
			 VALUES ($1,$2,$3,$4,$5,$6,$7, now())`,
			id, kunnr, name, cityVal, country, creditLimit, notes)
		if err != nil {
			return false, err
		}
		customers = append(customers, customerSeed{id: id, name: name})
	}

	type orderSeed struct {
		id        string
		quantity  int
		unitPrice float64
		currency  string
		status    string
	}
	orders := make([]orderSeed, 0, 40)
	for i := 0; i < 40; i++ {
		cust := customers[rng.Intn(len(customers))]
		id := uuid.NewString()
		vbeln := fmt.Sprintf("45%d", 1000000+i)
		status := pick(rng, orderStatuses)
		material := pick(rng, materials)
		quantity := pick(rng, quantities)
		unitPrice := roundCents(0.5 + rng.Float64()*(25.0-0.5))
		currency := pick(rng, currencies)
		_, err := tx.Exec(ctx,
			`INSERT INTO orders (id, vbeln, customer_id, status, material, quantity, unit_price, currency, created_at, updated_at)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,$8, now(), now())`,
			id, vbeln, cust.id, status, material, quantity, unitPrice, currency)
		if err != nil {
			return false, err
		}
		orders = append(orders, orderSeed{id: id, quantity: quantity, unitPrice: unitPrice, currency: currency, status: status})
	}

	for i, o := range orders {
		// intentionally skip invoices for ~15% of orders (messy real-world gap)
		if rng.Float64() < 0.15 {
			continue
		}
		invID := uuid.NewString()
		belnr := fmt.Sprintf("90%d", 2000000+i)
		amount := roundCents(float64(o.quantity) * o.unitPrice)
		invStatus := pick(rng, []string{"ISSUED", "PAID", "OVERDUE"})
		_, err := tx.Exec(ctx,
			`INSERT INTO invoices (id, belnr, order_id, amount, currency, status, issued_at)
			 VALUES ($1,$2,$3,$4,$5,$6, now())`,
			invID, belnr, o.id, amount, o.currency, invStatus)
		if err != nil {
			return false, err
		}

		if o.status == "SHIPPED" || rng.Float64() < 0.5 {
			shipID := uuid.NewString()
			trackingNo := fmt.Sprintf("TRK%d", 300000+i)
			shipStatus := pick(rng, []string{"PENDING", "DISPATCHED", "DELIVERED"})
			_, err := tx.Exec(ctx,
				`INSERT INTO shipments (id, tracking_no, order_id, carrier, status)
				 VALUES ($1,$2,$3,'PaperExpress Logistics',$4)`,
				shipID, trackingNo, o.id, shipStatus)
			if err != nil {
				return false, err
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func pick[T any](rng *rand.Rand, options []T) T {
	return options[rng.Intn(len(options))]
}

func roundCents(v float64) float64 {
	return float64(int(v*100+0.5)) / 100
}
