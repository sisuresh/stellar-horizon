package history

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math"
	"testing"

	"github.com/guregu/null"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"

	"github.com/stellar/go-stellar-sdk/ingest"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stellar/stellar-horizon/internal/test"
)

func TestTransactionToMap_muxed(t *testing.T) {
	innerSource := xdr.MuxedAccount{
		Type: xdr.CryptoKeyTypeKeyTypeMuxedEd25519,
		Med25519: &xdr.MuxedAccountMed25519{
			Id:      1,
			Ed25519: xdr.Uint256{3, 2, 1},
		},
	}
	innerAccountID := innerSource.ToAccountId()
	feeSource := xdr.MuxedAccount{
		Type: xdr.CryptoKeyTypeKeyTypeMuxedEd25519,
		Med25519: &xdr.MuxedAccountMed25519{
			Id:      1,
			Ed25519: xdr.Uint256{0, 1, 2},
		},
	}
	feeSourceAccountID := feeSource.ToAccountId()
	tx := ingest.LedgerTransaction{
		Index: 1,
		Envelope: xdr.TransactionEnvelope{
			Type: xdr.EnvelopeTypeEnvelopeTypeTxFeeBump,
			FeeBump: &xdr.FeeBumpTransactionEnvelope{
				Tx: xdr.FeeBumpTransaction{
					FeeSource: feeSource,
					Fee:       200,
					InnerTx: xdr.FeeBumpTransactionInnerTx{
						Type: xdr.EnvelopeTypeEnvelopeTypeTx,
						V1: &xdr.TransactionV1Envelope{
							Tx: xdr.Transaction{
								SourceAccount: innerSource,
								Operations: []xdr.Operation{
									{
										SourceAccount: &innerSource,
										Body: xdr.OperationBody{
											Type: xdr.OperationTypePayment,
											PaymentOp: &xdr.PaymentOp{
												Destination: innerSource,
												Asset:       xdr.Asset{Type: xdr.AssetTypeAssetTypeNative},
												Amount:      100,
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		Result: xdr.TransactionResultPair{
			TransactionHash: xdr.Hash{1, 2, 3},
			Result: xdr.TransactionResult{
				Result: xdr.TransactionResultResult{
					Code: xdr.TransactionResultCodeTxFeeBumpInnerSuccess,
					InnerResultPair: &xdr.InnerTransactionResultPair{
						TransactionHash: xdr.Hash{3, 2, 1},
						Result: xdr.InnerTransactionResult{
							Result: xdr.InnerTransactionResultResult{
								Results: &[]xdr.OperationResult{},
							},
						},
					},
					Results: &[]xdr.OperationResult{},
				},
			},
		},
		UnsafeMeta: xdr.TransactionMeta{
			V:          1,
			Operations: &[]xdr.OperationMeta{},
			V1: &xdr.TransactionMetaV1{
				TxChanges:  []xdr.LedgerEntryChange{},
				Operations: []xdr.OperationMeta{},
			},
		},
	}
	b := &transactionBatchInsertBuilder{
		encodingBuffer: xdr.NewEncodingBuffer(),
	}
	row, err := transactionToRow(tx, 20, b.encodingBuffer)
	assert.NoError(t, err)

	assert.Equal(t, innerAccountID.Address(), row.Account)

	assert.Equal(t, feeSourceAccountID.Address(), row.FeeAccount.String)

	assert.Equal(t, feeSource.Address(), row.FeeAccountMuxed.String)
}

func TestTransactionToMap_SourceMuxedAndFeeSourceUnmuxed(t *testing.T) {
	innerSource := xdr.MuxedAccount{
		Type: xdr.CryptoKeyTypeKeyTypeMuxedEd25519,
		Med25519: &xdr.MuxedAccountMed25519{
			Id:      1,
			Ed25519: xdr.Uint256{3, 2, 1},
		},
	}
	innerAccountID := innerSource.ToAccountId()
	feeSource := xdr.MuxedAccount{
		Type:    xdr.CryptoKeyTypeKeyTypeEd25519,
		Ed25519: &xdr.Uint256{0, 1, 2},
	}
	tx := ingest.LedgerTransaction{
		Index: 1,
		Envelope: xdr.TransactionEnvelope{
			Type: xdr.EnvelopeTypeEnvelopeTypeTxFeeBump,
			FeeBump: &xdr.FeeBumpTransactionEnvelope{
				Tx: xdr.FeeBumpTransaction{
					FeeSource: feeSource,
					Fee:       200,
					InnerTx: xdr.FeeBumpTransactionInnerTx{
						Type: xdr.EnvelopeTypeEnvelopeTypeTx,
						V1: &xdr.TransactionV1Envelope{
							Tx: xdr.Transaction{
								SourceAccount: innerSource,
								Operations: []xdr.Operation{
									{
										SourceAccount: &innerSource,
										Body: xdr.OperationBody{
											Type: xdr.OperationTypePayment,
											PaymentOp: &xdr.PaymentOp{
												Destination: innerSource,
												Asset:       xdr.Asset{Type: xdr.AssetTypeAssetTypeNative},
												Amount:      100,
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		Result: xdr.TransactionResultPair{
			TransactionHash: xdr.Hash{1, 2, 3},
			Result: xdr.TransactionResult{
				Result: xdr.TransactionResultResult{
					Code: xdr.TransactionResultCodeTxFeeBumpInnerSuccess,
					InnerResultPair: &xdr.InnerTransactionResultPair{
						TransactionHash: xdr.Hash{3, 2, 1},
						Result: xdr.InnerTransactionResult{
							Result: xdr.InnerTransactionResultResult{
								Results: &[]xdr.OperationResult{},
							},
						},
					},
					Results: &[]xdr.OperationResult{},
				},
			},
		},
		UnsafeMeta: xdr.TransactionMeta{
			V:          1,
			Operations: &[]xdr.OperationMeta{},
			V1: &xdr.TransactionMetaV1{
				TxChanges:  []xdr.LedgerEntryChange{},
				Operations: []xdr.OperationMeta{},
			},
		},
	}
	b := &transactionBatchInsertBuilder{
		encodingBuffer: xdr.NewEncodingBuffer(),
	}
	row, err := transactionToRow(tx, 20, b.encodingBuffer)
	assert.NoError(t, err)

	assert.Equal(t, innerAccountID.Address(), row.Account)

	assert.Equal(t, feeSource.Address(), row.FeeAccount.String)

	assert.False(t, row.FeeAccountMuxed.Valid)
}

func TestTransactionToMap_Preconditions(t *testing.T) {
	source := xdr.MuxedAccount{
		Type:    xdr.CryptoKeyTypeKeyTypeEd25519,
		Ed25519: &xdr.Uint256{3, 2, 1},
	}
	minSeqNum := xdr.SequenceNumber(math.MaxInt64)
	signerKey := xdr.SignerKey{
		Type:    xdr.SignerKeyTypeSignerKeyTypeEd25519,
		Ed25519: source.Ed25519,
	}
	tx := ingest.LedgerTransaction{
		Index: 1,
		Envelope: xdr.TransactionEnvelope{
			Type: xdr.EnvelopeTypeEnvelopeTypeTx,
			V1: &xdr.TransactionV1Envelope{
				Tx: xdr.Transaction{
					SourceAccount: source,
					Operations: []xdr.Operation{
						{
							SourceAccount: &source,
							Body: xdr.OperationBody{
								Type: xdr.OperationTypePayment,
								PaymentOp: &xdr.PaymentOp{
									Destination: source,
									Asset:       xdr.Asset{Type: xdr.AssetTypeAssetTypeNative},
									Amount:      100,
								},
							},
						},
					},
					Cond: xdr.Preconditions{
						Type: xdr.PreconditionTypePrecondV2,
						V2: &xdr.PreconditionsV2{
							// The important bit.
							TimeBounds: &xdr.TimeBounds{
								MinTime: 1000,
								MaxTime: 2000,
							},
							LedgerBounds: &xdr.LedgerBounds{
								MinLedger: 5,
								MaxLedger: 10,
							},
							MinSeqNum:       &minSeqNum,
							MinSeqAge:       xdr.Duration(math.MaxUint64),
							MinSeqLedgerGap: xdr.Uint32(3),
							ExtraSigners:    []xdr.SignerKey{signerKey},
						},
					},
				},
			},
		},
		Result: xdr.TransactionResultPair{
			TransactionHash: xdr.Hash{1, 2, 3},
			Result: xdr.TransactionResult{
				Result: xdr.TransactionResultResult{
					Code: xdr.TransactionResultCodeTxFeeBumpInnerSuccess,
					InnerResultPair: &xdr.InnerTransactionResultPair{
						TransactionHash: xdr.Hash{3, 2, 1},
						Result: xdr.InnerTransactionResult{
							Result: xdr.InnerTransactionResultResult{
								Results: &[]xdr.OperationResult{},
							},
						},
					},
					Results: &[]xdr.OperationResult{},
				},
			},
		},
		UnsafeMeta: xdr.TransactionMeta{
			V:          1,
			Operations: &[]xdr.OperationMeta{},
			V1: &xdr.TransactionMetaV1{
				TxChanges:  []xdr.LedgerEntryChange{},
				Operations: []xdr.OperationMeta{},
			},
		},
	}
	row, err := transactionToRow(tx, 20, xdr.NewEncodingBuffer())
	assert.NoError(t, err)

	assert.Equal(t, null.IntFrom(1000), row.TimeBounds.Lower)
	assert.Equal(t, null.IntFrom(2000), row.TimeBounds.Upper)

	assert.Equal(t, null.IntFrom(5), row.LedgerBounds.MinLedger)
	assert.Equal(t, null.IntFrom(10), row.LedgerBounds.MaxLedger)

	assert.Equal(t, null.IntFrom(int64(minSeqNum)), row.MinAccountSequence)
	assert.Equal(t, null.StringFrom(fmt.Sprint(uint64(math.MaxUint64))), row.MinAccountSequenceAge)
	assert.Equal(t, null.IntFrom(3), row.MinAccountSequenceLedgerGap)
	assert.Equal(t, pq.StringArray{signerKey.Address()}, row.ExtraSigners)
}

func TestTransactionToRowV2Envelopes(t *testing.T) {
	source := xdr.MustMuxedAddress("GD6WNNTW664WH7FXC5RUMUTF7P5QSURC2IT36VOQEEGFZ4UWUEQGECAL")
	feeSource := xdr.MustMuxedAddress("GCE4HENKZ3ZIHQY4VEYCVX5ZE5LNDIN3FH4MHZCWFKXQZGQIOGAO77CN")
	decorated := xdr.DecoratedSignature{Hint: xdr.SignatureHint{1, 2, 3, 4}, Signature: bytes.Repeat([]byte{0xaa}, 64)}
	keyed := xdr.Ed25519KeyedSignature{Ed25519: xdr.Uint256{7}}
	copy(keyed.Signature[:], bytes.Repeat([]byte{0xbb}, 64))
	mlDsa := xdr.MlDsa65Signature{KeyId: xdr.Hash{9}}
	copy(mlDsa.Signature[:], bytes.Repeat([]byte{0xcc}, 3309))
	preimage := []byte("preimage")
	mixed := []xdr.TransactionSignature{
		{Type: xdr.TransactionSignatureTypeTxSignatureHashX, Preimage: &preimage},
		{Type: xdr.TransactionSignatureTypeTxSignatureEd25519, Ed25519: &keyed},
		{Type: xdr.TransactionSignatureTypeTxSignatureMlDsa65, MlDsa65: &mlDsa},
	}
	keyedOnly := []xdr.TransactionSignature{{Type: xdr.TransactionSignatureTypeTxSignatureEd25519, Ed25519: &keyed}}
	b64 := func(b byte) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 64)) }
	wantMixed := pq.StringArray{base64.StdEncoding.EncodeToString(preimage), b64(0xbb), base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0xcc}, 3309))}
	wantDecorated := pq.StringArray{b64(0xaa)}
	wantKeyed := pq.StringArray{b64(0xbb)}

	innerTx := xdr.Transaction{SourceAccount: source, Fee: 100, SeqNum: 1}
	v1Inner := xdr.FeeBumpTransactionInnerTx{
		Type: xdr.EnvelopeTypeEnvelopeTypeTx,
		V1:   &xdr.TransactionV1Envelope{Tx: innerTx, Signatures: []xdr.DecoratedSignature{decorated}},
	}
	v2Inner := xdr.FeeBumpTransactionInnerTx{
		Type: xdr.EnvelopeTypeEnvelopeTypeTxV2,
		V2:   &xdr.TransactionV2Envelope{Tx: innerTx, Signatures: mixed},
	}
	feeBump := func(inner xdr.FeeBumpTransactionInnerTx) xdr.FeeBumpTransaction {
		return xdr.FeeBumpTransaction{FeeSource: feeSource, Fee: 400, InnerTx: inner}
	}
	meta := xdr.TransactionMeta{
		V:          1,
		Operations: &[]xdr.OperationMeta{},
		V1:         &xdr.TransactionMetaV1{TxChanges: []xdr.LedgerEntryChange{}, Operations: []xdr.OperationMeta{}},
	}
	feeBumpResult := xdr.TransactionResultPair{
		TransactionHash: xdr.Hash{1, 2, 3},
		Result: xdr.TransactionResult{Result: xdr.TransactionResultResult{
			Code: xdr.TransactionResultCodeTxFeeBumpInnerSuccess,
			InnerResultPair: &xdr.InnerTransactionResultPair{
				TransactionHash: xdr.Hash{3, 2, 1},
				Result: xdr.InnerTransactionResult{Result: xdr.InnerTransactionResultResult{
					Results: &[]xdr.OperationResult{},
				}},
			},
		}},
	}
	innerHash := xdr.Hash{3, 2, 1}

	t.Run("v2", func(t *testing.T) {
		row, err := transactionToRow(ingest.LedgerTransaction{
			Index: 1,
			Envelope: xdr.TransactionEnvelope{
				Type: xdr.EnvelopeTypeEnvelopeTypeTxV2,
				V2:   &xdr.TransactionV2Envelope{Tx: innerTx, Signatures: mixed},
			},
			Result: xdr.TransactionResultPair{
				TransactionHash: xdr.Hash{1, 2, 3},
				Result: xdr.TransactionResult{Result: xdr.TransactionResultResult{
					Code:    xdr.TransactionResultCodeTxSuccess,
					Results: &[]xdr.OperationResult{},
				}},
			},
			UnsafeMeta: meta,
		}, 20, xdr.NewEncodingBuffer())
		assert.NoError(t, err)
		assert.Equal(t, source.Address(), row.Account)
		assert.Equal(t, int64(100), row.MaxFee)
		assert.Equal(t, wantMixed, row.Signatures)
		assert.Nil(t, row.InnerSignatures)
		assert.False(t, row.InnerTransactionHash.Valid)
		assert.False(t, row.FeeAccount.Valid)
	})

	for _, tc := range []struct {
		name         string
		envelope     xdr.TransactionEnvelope
		outer, inner pq.StringArray
	}{
		{
			name: "v1 fee bump, v2 inner",
			envelope: xdr.TransactionEnvelope{
				Type:    xdr.EnvelopeTypeEnvelopeTypeTxFeeBump,
				FeeBump: &xdr.FeeBumpTransactionEnvelope{Tx: feeBump(v2Inner), Signatures: []xdr.DecoratedSignature{decorated}},
			},
			outer: wantDecorated, inner: wantMixed,
		},
		{
			name: "v2 fee bump, v1 inner",
			envelope: xdr.TransactionEnvelope{
				Type:      xdr.EnvelopeTypeEnvelopeTypeTxFeeBumpV2,
				FeeBumpV2: &xdr.FeeBumpTransactionV2Envelope{Tx: feeBump(v1Inner), Signatures: mixed},
			},
			outer: wantMixed, inner: wantDecorated,
		},
		{
			name: "v2 fee bump, v2 inner",
			envelope: xdr.TransactionEnvelope{
				Type:      xdr.EnvelopeTypeEnvelopeTypeTxFeeBumpV2,
				FeeBumpV2: &xdr.FeeBumpTransactionV2Envelope{Tx: feeBump(v2Inner), Signatures: keyedOnly},
			},
			outer: wantKeyed, inner: wantMixed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row, err := transactionToRow(ingest.LedgerTransaction{
				Index:      1,
				Envelope:   tc.envelope,
				Result:     feeBumpResult,
				UnsafeMeta: meta,
			}, 20, xdr.NewEncodingBuffer())
			assert.NoError(t, err)
			assert.Equal(t, source.Address(), row.Account)
			assert.Equal(t, feeSource.Address(), row.FeeAccount.String)
			assert.Equal(t, null.IntFrom(400), row.NewMaxFee)
			assert.Equal(t, null.StringFrom(hex.EncodeToString(innerHash[:])), row.InnerTransactionHash)
			assert.Equal(t, tc.outer, row.Signatures)
			assert.Equal(t, tc.inner, row.InnerSignatures)
		})
	}
}

func TestInsertTransactionMlDsaSignatures(t *testing.T) {
	tt := test.Start(t)
	defer tt.Finish()
	test.ResetHorizonDB(t, tt.HorizonDB)
	q := &Q{tt.HorizonSession()}

	mlDsa := xdr.MlDsa65Signature{KeyId: xdr.Hash{9}}
	copy(mlDsa.Signature[:], bytes.Repeat([]byte{0xcc}, 3309))
	hash := xdr.Hash{1, 2, 3}
	tx := ingest.LedgerTransaction{
		Index: 1,
		Envelope: xdr.TransactionEnvelope{
			Type: xdr.EnvelopeTypeEnvelopeTypeTxV2,
			V2: &xdr.TransactionV2Envelope{
				Tx: xdr.Transaction{
					SourceAccount: xdr.MustMuxedAddress("GD6WNNTW664WH7FXC5RUMUTF7P5QSURC2IT36VOQEEGFZ4UWUEQGECAL"),
					Fee:           100,
					SeqNum:        1,
				},
				Signatures: []xdr.TransactionSignature{{Type: xdr.TransactionSignatureTypeTxSignatureMlDsa65, MlDsa65: &mlDsa}},
			},
		},
		Result: xdr.TransactionResultPair{
			TransactionHash: hash,
			Result: xdr.TransactionResult{FeeCharged: 100, Result: xdr.TransactionResultResult{
				Code:    xdr.TransactionResultCodeTxSuccess,
				Results: &[]xdr.OperationResult{},
			}},
		},
		UnsafeMeta: xdr.TransactionMeta{
			V:          1,
			Operations: &[]xdr.OperationMeta{},
			V1:         &xdr.TransactionMetaV1{TxChanges: []xdr.LedgerEntryChange{}, Operations: []xdr.OperationMeta{}},
		},
	}
	want := pq.StringArray{base64.StdEncoding.EncodeToString(mlDsa.Signature[:])}
	// Rows longer than varchar(96) would block the next test's migrate-down.
	defer func() {
		for _, table := range []string{"history_transactions", "history_transactions_filtered_tmp"} {
			_, err := q.ExecRaw(tt.Ctx, "DELETE FROM "+table+" WHERE transaction_hash = ?", hex.EncodeToString(hash[:]))
			assert.NoError(t, err)
		}
	}()

	for table, builder := range map[string]TransactionBatchInsertBuilder{
		"history_transactions":              q.NewTransactionBatchInsertBuilder(),
		"history_transactions_filtered_tmp": q.NewTransactionFilteredTmpBatchInsertBuilder(),
	} {
		assert.NoError(t, q.Begin(tt.Ctx))
		assert.NoError(t, builder.Add(tx, 20))
		assert.NoError(t, builder.Exec(tt.Ctx, q))
		assert.NoError(t, q.Commit())

		var rows []struct {
			Signatures pq.StringArray `db:"signatures"`
		}
		assert.NoError(t, q.SelectRaw(tt.Ctx, &rows,
			"SELECT signatures FROM "+table+" WHERE transaction_hash = ?", hex.EncodeToString(hash[:])))
		if assert.Len(t, rows, 1, table) {
			assert.Equal(t, want, rows[0].Signatures, table)
		}
	}
}

func TestFormatSignersPublicKey(t *testing.T) {
	raw := bytes.Repeat([]byte{1}, 1952)
	pk := xdr.SignerPublicKey{Type: xdr.SignerPublicKeyTypeSignerPublicKeyMlDsa65, MlDsa65: &raw}
	hash, err := pk.PublicKeyHash()
	assert.NoError(t, err)
	hashKey := xdr.SignerKey{Type: xdr.SignerKeyTypeSignerKeyTypePublicKeyHash, PublicKeyHash: &hash}
	got, err := formatSigners([]xdr.SignerKey{{Type: xdr.SignerKeyTypeSignerKeyTypePublicKey, PublicKey: &pk}, hashKey})
	assert.NoError(t, err)
	assert.Equal(t, pq.StringArray{hashKey.Address(), hashKey.Address()}, got)
}
