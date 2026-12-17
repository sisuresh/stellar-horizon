package ingest

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/protocols/horizon/effects"
	"github.com/stellar/go-stellar-sdk/protocols/horizon/operations"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stellar/stellar-horizon/internal/db2"
	"github.com/stellar/stellar-horizon/internal/db2/history"
	"github.com/stellar/stellar-horizon/internal/db2/schema"
	"github.com/stellar/stellar-horizon/internal/ingest/filters"

	supportdb "github.com/stellar/go-stellar-sdk/support/db"
	dbtest "github.com/stellar/go-stellar-sdk/support/db/dbtest"
)

const (
	// coreTestLCMDir is the parent directory whose child directories each
	// contain XDR-encoded LedgerCloseMeta files produced by stellar-core's
	// tests. Each child directory becomes its own top-level sub-test.
	coreTestLCMDir = "./testdata/test-lcms/"
	// coreTestNetworkPassphrase is the network passphrase used by
	// stellar-core's unit tests.
	coreTestNetworkPassphrase = "(V) (;,,;) (V)"
)

// readLedgerCloseMetasFromFile reads all framed XDR LedgerCloseMeta records
// from the given file path.
func readLedgerCloseMetasFromFile(t *testing.T, path string) []xdr.LedgerCloseMeta {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()

	stream := xdr.NewStream(file)
	var ledgers []xdr.LedgerCloseMeta
	for {
		var lcm xdr.LedgerCloseMeta
		readErr := stream.ReadOne(&lcm)
		if readErr == io.EOF {
			break
		}
		require.NoError(t, readErr, "failed to decode LedgerCloseMeta from %s", path)
		ledgers = append(ledgers, lcm)
	}
	return ledgers
}

// ingestCoreLCMFile ingests every LedgerCloseMeta in path into its own test
// database, so parallel sub-tests don't conflict.
func ingestCoreLCMFile(t *testing.T, path string) *history.Q {
	t.Helper()
	testDB := dbtest.Postgres(t)
	t.Cleanup(testDB.Close)

	dbConn := testDB.Open()
	t.Cleanup(func() { _ = dbConn.Close() })

	_, err := schema.Migrate(dbConn.DB, schema.MigrateUp, 0)
	require.NoError(t, err, "failed to run migrations")

	historyQ := &history.Q{SessionInterface: &supportdb.Session{DB: dbConn}}

	ledgers := readLedgerCloseMetasFromFile(t, path)
	if len(ledgers) == 0 {
		t.Skipf("no LedgerCloseMeta records in %s, skipping", path)
	}
	t.Logf("decoded %d LedgerCloseMeta(s)", len(ledgers))

	ctx := context.Background()
	runner := ProcessorRunner{
		ctx: ctx,
		config: Config{
			NetworkPassphrase:        coreTestNetworkPassphrase,
			SkipProtocolVersionCheck: true,
		},
		historyQ: historyQ,
		session:  historyQ,
		filters:  filters.NewFilters(coreTestNetworkPassphrase),
	}

	// Run the full pipeline (change + transaction processors) on
	// each ledger sequentially, inside a DB transaction.
	for i, lcm := range ledgers {
		t.Logf("ingesting ledger %d through all processors", lcm.LedgerSequence())

		require.NoError(t, historyQ.Begin(ctx),
			"failed to begin transaction for ledger index %d", i)
		defer historyQ.Rollback()

		_, err := runner.RunAllProcessorsOnLedger(lcm)
		require.NoError(t, err,
			"RunAllProcessorsOnLedger failed on ledger %d (index %d)",
			lcm.LedgerSequence(), i)

		require.NoError(t, historyQ.Commit(),
			"failed to commit transaction for ledger index %d", i)
	}

	t.Logf("successfully ingested %d ledgers through all processors", len(ledgers))
	return historyQ
}

// TestCoreLCMIngestion walks every child directory of coreTestLCMDir, reads
// every .xdr file in each directory, decodes framed LedgerCloseMeta records,
// and runs Horizon's ingestion processors against an isolated test database
// to verify that ingestion succeeds without errors.
//
// The test exercises:
//   - XDR decoding of LedgerCloseMeta streams
//   - Extraction of ledger entry changes (via change readers)
//   - Extraction of transactions (via transaction readers)
func TestCoreLCMIngestion(t *testing.T) {
	// Walk every child directory under coreTestLCMDir.  Each child
	// becomes a top-level sub-test, and every .xdr file inside it
	// becomes a nested sub-test.
	topEntries, err := os.ReadDir(coreTestLCMDir)
	require.NoError(t, err, "cannot read LCM test directory %s", coreTestLCMDir)
	require.NotEmpty(t, topEntries, "no entries found in %s", coreTestLCMDir)

	for _, dirEntry := range topEntries {
		if !dirEntry.IsDir() {
			continue
		}

		dirName := dirEntry.Name()
		dirPath := filepath.Join(coreTestLCMDir, dirName)

		t.Run(dirName, func(t *testing.T) {
			files, err := os.ReadDir(dirPath)
			require.NoError(t, err, "cannot read directory %s", dirPath)

			for _, fileEntry := range files {
				if fileEntry.IsDir() || filepath.Ext(fileEntry.Name()) != ".xdr" {
					continue
				}

				t.Run(fileEntry.Name(), func(t *testing.T) {
					t.Parallel()
					ingestCoreLCMFile(t, filepath.Join(dirPath, fileEntry.Name()))
				})
			}
		})
	}
}

// TestCoreLCMMuxedContractDestination checks that SAC transfers and mints to a
// muxed contract (CAP-0084) keep the muxed id in asset_balance_changes and on
// the contract_credited effect.
func TestCoreLCMMuxedContractDestination(t *testing.T) {
	const (
		sender   = "GCE4HENKZ3ZIHQY4VEYCVX5ZE5LNDIN3FH4MHZCWFKXQZGQIOGAO77CN"
		contract = "CAA3QKIP2SNVXUJTB4HKOGF55JTSSMQGED3FZYNHMNSXYV3DRRMAWA3Y"
	)
	type balanceChange struct {
		ledger        int32
		changeType    string
		from          string
		muxedID       string
		muxedContract string
	}
	transfer := balanceChange{23, "transfer", sender, "987654321987654321",
		"WAA3QKIP2SNVXUJTB4HKOGF55JTSSMQGED3FZYNHMNSXYV3DRRMAWDNU3JPX55ASWEDNS"}
	mint := balanceChange{25, "mint", "", "111222333444555666",
		"WAA3QKIP2SNVXUJTB4HKOGF55JTSSMQGED3FZYNHMNSXYV3DRRMAWAMLEQPXYDMDSLJLI"}
	for file, expected := range map[string][]balanceChange{
		"8fe0b7272f3a072f.xdr": {transfer, mint},
		"938fb779c48ac3af.xdr": {transfer},
	} {
		t.Run(file, func(t *testing.T) {
			historyQ := ingestCoreLCMFile(t, filepath.Join(coreTestLCMDir, "InvokeHostFunctionTests", file))
			ctx := context.Background()
			for _, want := range expected {
				ops, _, err := historyQ.Operations().ForLedger(ctx, want.ledger).Fetch(ctx)
				require.NoError(t, err)
				require.Len(t, ops, 1)

				var details struct {
					AssetBalanceChanges []map[string]interface{} `json:"asset_balance_changes"`
				}
				require.NoError(t, ops[0].UnmarshalDetails(&details))
				require.Len(t, details.AssetBalanceChanges, 1)
				change := details.AssetBalanceChanges[0]
				require.Equal(t, want.changeType, change["type"])
				require.Equal(t, contract, change["to"])
				require.Equal(t, want.muxedID, change["destination_muxed_id"])
				if want.from == "" {
					require.NotContains(t, change, "from")
				} else {
					require.Equal(t, want.from, change["from"])
				}

				ledgerEffects, err := historyQ.EffectsForLedger(ctx, want.ledger,
					db2.PageQuery{Order: db2.OrderAscending, Limit: 10})
				require.NoError(t, err)
				var credits []history.Effect
				for _, effect := range ledgerEffects {
					if effect.Type == history.EffectContractCredited {
						credits = append(credits, effect)
					}
				}
				require.Len(t, credits, 1)
				// Decode the way the /effects endpoint does.
				var credit effects.ContractCredited
				require.NoError(t, credits[0].UnmarshalDetails(&credit))
				require.Equal(t, contract, credit.Contract)
				require.Equal(t, want.muxedContract, credit.ContractMuxed)
				require.Equal(t, want.muxedID, strconv.FormatUint(credit.ContractMuxedID, 10))
			}
		})
	}
}

func expectedSignatures(sigs []xdr.TransactionSignature) []string {
	out := make([]string, len(sigs))
	for i, sig := range sigs {
		switch sig.Type {
		case xdr.TransactionSignatureTypeTxSignatureEd25519:
			keyed := sig.MustEd25519()
			out[i] = base64.StdEncoding.EncodeToString(keyed.Signature[:])
		case xdr.TransactionSignatureTypeTxSignatureMlDsa65:
			mlDsa := sig.MustMlDsa65()
			out[i] = base64.StdEncoding.EncodeToString(mlDsa.Signature[:])
		default:
			out[i] = base64.StdEncoding.EncodeToString(sig.MustLegacy().Signature)
		}
	}
	return out
}

func requireSignatures(t *testing.T, want []string, got []string) {
	if len(want) == 0 {
		require.Empty(t, got)
	} else {
		require.Equal(t, want, got)
	}
}

// TestCoreLCMV2Envelopes checks the stored transaction rows of the CAP-0091
// V2 and fee-bump V2 envelopes in the captured meta.
func TestCoreLCMV2Envelopes(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(coreTestLCMDir, "*", "*.xdr"))
	require.NoError(t, err)

	seen := map[string]int{}
	for _, path := range files {
		var txs []ingest.LedgerTransaction
		for _, lcm := range readLedgerCloseMetasFromFile(t, path) {
			reader, err := ingest.NewLedgerTransactionReaderFromLedgerCloseMeta(coreTestNetworkPassphrase, lcm)
			require.NoError(t, err)
			for {
				tx, err := reader.Read()
				if err == io.EOF {
					break
				}
				require.NoError(t, err)
				env := tx.Envelope
				if env.Type == xdr.EnvelopeTypeEnvelopeTypeTxV2 || env.Type == xdr.EnvelopeTypeEnvelopeTypeTxFeeBumpV2 ||
					(env.Type == xdr.EnvelopeTypeEnvelopeTypeTxFeeBump && env.FeeBump.Tx.InnerTx.Type == xdr.EnvelopeTypeEnvelopeTypeTxV2) {
					txs = append(txs, tx)
				}
			}
		}
		if len(txs) == 0 {
			continue
		}

		rel, err := filepath.Rel(coreTestLCMDir, path)
		require.NoError(t, err)
		t.Run(rel, func(t *testing.T) {
			historyQ := ingestCoreLCMFile(t, path)
			for _, tx := range txs {
				env := tx.Envelope
				var row history.Transaction
				require.NoError(t, historyQ.TransactionByHash(context.Background(), &row,
					hex.EncodeToString(tx.Result.TransactionHash[:])))
				sourceAccount := env.SourceAccount()
				require.Equal(t, sourceAccount.ToAccountId().Address(), row.Account)

				if !env.IsFeeBump() {
					seen["v2"]++
					requireSignatures(t, expectedSignatures(env.V2.Signatures), row.Signatures)
					require.False(t, row.InnerTransactionHash.Valid)
					require.Empty(t, row.InnerSignatures)
					continue
				}

				var fb xdr.FeeBumpTransaction
				var outer []xdr.TransactionSignature
				if env.Type == xdr.EnvelopeTypeEnvelopeTypeTxFeeBumpV2 {
					seen["fee bump v2"]++
					fb, outer = env.FeeBumpV2.Tx, env.FeeBumpV2.Signatures
				} else {
					seen["fee bump, v2 inner"]++
					fb = env.FeeBump.Tx
					for i := range env.FeeBump.Signatures {
						outer = append(outer, xdr.TransactionSignature{
							Type:   xdr.TransactionSignatureTypeTxSignatureLegacy,
							Legacy: &env.FeeBump.Signatures[i],
						})
					}
				}
				var inner []xdr.TransactionSignature
				if fb.InnerTx.Type == xdr.EnvelopeTypeEnvelopeTypeTxV2 {
					inner = fb.InnerTx.V2.Signatures
				} else {
					for i := range fb.InnerTx.V1.Signatures {
						inner = append(inner, xdr.TransactionSignature{
							Type:   xdr.TransactionSignatureTypeTxSignatureLegacy,
							Legacy: &fb.InnerTx.V1.Signatures[i],
						})
					}
				}
				innerHash := tx.Result.InnerHash()
				require.Equal(t, hex.EncodeToString(innerHash[:]), row.InnerTransactionHash.String)
				require.Equal(t, fb.FeeSource.ToAccountId().Address(), row.FeeAccount.String)
				require.Equal(t, int64(fb.Fee), row.NewMaxFee.Int64)
				requireSignatures(t, expectedSignatures(outer), row.Signatures)
				requireSignatures(t, expectedSignatures(inner), row.InnerSignatures)
			}
		})
	}
	require.NotZero(t, seen["v2"], "no V2 envelope in the captured meta")
	require.NotZero(t, seen["fee bump v2"], "no fee-bump V2 envelope in the captured meta")
	require.NotZero(t, seen["fee bump, v2 inner"], "no fee bump with a V2 inner in the captured meta")
}

func mlDsaSignatures(sigs []xdr.TransactionSignature) []string {
	var out []string
	for _, sig := range sigs {
		if mlDsa, ok := sig.GetMlDsa65(); ok {
			out = append(out, base64.StdEncoding.EncodeToString(mlDsa.Signature[:]))
		}
	}
	return out
}

func mlDsaSignerAddress(t *testing.T, key xdr.SignerKey) (string, bool) {
	if key.Type != xdr.SignerKeyTypeSignerKeyTypePublicKey && key.Type != xdr.SignerKeyTypeSignerKeyTypePublicKeyHash {
		return "", false
	}
	stored, err := key.StoredForm()
	require.NoError(t, err)
	return stored.Address(), true
}

// TestCoreLCMMlDsa checks set_options signer details, signer effects, R… account
// signers and stored ML-DSA signatures for the CAP-0092 captures.
func TestCoreLCMMlDsa(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(coreTestLCMDir, "MlDsaTests", "*.xdr"))
	require.NoError(t, err)
	require.NotEmpty(t, files)

	type setOptionsOp struct {
		ledger    int32
		hash      string
		appOrder  int32
		address   string
		weight    int
		sponsored bool
	}
	type signedTx struct {
		hash         string
		outer, inner []string
	}

	seen := map[string]int{}
	for _, path := range files {
		var setOps []setOptionsOp
		var signed []signedTx
		final := map[string]map[string]int32{}
		for _, lcm := range readLedgerCloseMetasFromFile(t, path) {
			reader, err := ingest.NewLedgerTransactionReaderFromLedgerCloseMeta(coreTestNetworkPassphrase, lcm)
			require.NoError(t, err)
			ledger := int32(lcm.LedgerSequence())
			for {
				tx, err := reader.Read()
				if err == io.EOF {
					break
				}
				require.NoError(t, err)
				if !tx.Result.Successful() {
					continue
				}
				env := tx.Envelope
				hash := hex.EncodeToString(tx.Result.TransactionHash[:])
				sponsoring := map[string]bool{}
				for i, op := range env.Operations() {
					source := env.SourceAccount()
					if op.SourceAccount != nil {
						source = *op.SourceAccount
					}
					account := source.ToAccountId().Address()
					switch op.Body.Type {
					case xdr.OperationTypeBeginSponsoringFutureReserves:
						sponsoring[op.Body.BeginSponsoringFutureReservesOp.SponsoredId.Address()] = true
					case xdr.OperationTypeEndSponsoringFutureReserves:
						delete(sponsoring, account)
					case xdr.OperationTypeAccountMerge:
						delete(final, account)
					case xdr.OperationTypeSetOptions:
						signer := op.Body.SetOptionsOp.Signer
						if signer == nil {
							continue
						}
						address, ok := mlDsaSignerAddress(t, signer.Key)
						if !ok {
							continue
						}
						if final[account] == nil {
							final[account] = map[string]int32{}
						}
						prev := final[account][address]
						final[account][address] = int32(signer.Weight)
						setOps = append(setOps, setOptionsOp{ledger, hash, int32(i + 1), address, int(signer.Weight),
							sponsoring[account] && signer.Weight > 0 && prev == 0})
					}
				}

				st := signedTx{hash: hash}
				switch env.Type {
				case xdr.EnvelopeTypeEnvelopeTypeTxV2:
					st.outer = mlDsaSignatures(env.V2.Signatures)
					seen["v2"] += len(st.outer)
				case xdr.EnvelopeTypeEnvelopeTypeTxFeeBumpV2:
					st.outer = mlDsaSignatures(env.FeeBumpV2.Signatures)
					seen["fee bump outer"] += len(st.outer)
				}
				if env.IsFeeBump() {
					if inner := env.FeeBumpInnerEnvelope(); inner.Type == xdr.EnvelopeTypeEnvelopeTypeTxV2 {
						st.inner = mlDsaSignatures(inner.V2.Signatures)
						seen["fee bump inner"] += len(st.inner)
					}
				}
				if len(st.outer)+len(st.inner) > 0 {
					signed = append(signed, st)
				}
			}
		}
		if len(setOps) == 0 && len(signed) == 0 {
			continue
		}

		t.Run(filepath.Base(path), func(t *testing.T) {
			historyQ := ingestCoreLCMFile(t, path)
			ctx := context.Background()

			for _, s := range setOps {
				ops, _, err := historyQ.Operations().ForLedger(ctx, s.ledger).Fetch(ctx)
				require.NoError(t, err)
				var found bool
				for _, op := range ops {
					if op.Type != xdr.OperationTypeSetOptions || op.TransactionHash != s.hash || op.ApplicationOrder != s.appOrder {
						continue
					}
					var details operations.SetOptions
					require.NoError(t, op.UnmarshalDetails(&details))
					require.Equal(t, s.address, details.SignerKey)
					require.NotNil(t, details.SignerWeight)
					require.Equal(t, s.weight, *details.SignerWeight)
					if s.sponsored {
						require.NotEmpty(t, details.Sponsor, "no sponsor on sponsored signer add %s", s.address)
						seen["sponsored add"]++
					}
					found = true
				}
				require.True(t, found, "set_options op %d of %s not ingested", s.appOrder, s.hash)
				seen["set_options"]++
				if s.weight == 0 {
					continue
				}
				ledgerEffects, err := historyQ.EffectsForLedger(ctx, s.ledger,
					db2.PageQuery{Order: db2.OrderAscending, Limit: 200})
				require.NoError(t, err)
				var effect bool
				for _, e := range ledgerEffects {
					if e.Type != history.EffectSignerCreated && e.Type != history.EffectSignerUpdated {
						continue
					}
					var d struct {
						PublicKey string `json:"public_key"`
					}
					require.NoError(t, e.UnmarshalDetails(&d))
					effect = effect || d.PublicKey == s.address
				}
				require.True(t, effect, "no signer effect for %s in ledger %d", s.address, s.ledger)
				seen["signer effect"]++
			}

			for _, st := range signed {
				var row history.Transaction
				require.NoError(t, historyQ.TransactionByHash(ctx, &row, st.hash))
				for _, sig := range st.outer {
					require.Contains(t, []string(row.Signatures), sig)
				}
				for _, sig := range st.inner {
					require.Contains(t, []string(row.InnerSignatures), sig)
				}
			}

			for account, signers := range final {
				rows, err := historyQ.GetAccountSignersByAccountID(ctx, account)
				require.NoError(t, err)
				for address, weight := range signers {
					var found bool
					for _, row := range rows {
						if row.Signer == address {
							require.NotZero(t, weight, "removed signer %s still on %s", address, account)
							require.Equal(t, weight, row.Weight)
							found = true
						}
					}
					if weight == 0 {
						continue
					}
					require.Len(t, address, 63)
					require.Equal(t, byte('R'), address[0])
					require.True(t, found, "signer %s missing on %s", address, account)
					seen["account signer"]++
				}
			}
		})
	}
	t.Logf("checked: %v", seen)
	for _, k := range []string{"set_options", "signer effect", "sponsored add", "v2", "fee bump inner", "fee bump outer", "account signer"} {
		require.NotZero(t, seen[k], "no %s in the captured meta", k)
	}
}
