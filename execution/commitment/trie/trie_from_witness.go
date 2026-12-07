package trie

import (
	"bytes"
	"fmt"
	"math/bits"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/commitment/witness/opstream"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func BuildTrieFromWitness(witness *opstream.Witness, trace bool) (*Trie, error) {
	var b witnessTrieBuilder
	for _, operator := range witness.Operators {
		switch op := operator.(type) {
		case *opstream.OperatorLeafValue:
			if trace {
				fmt.Printf("LEAF ")
			}
			hashLeaf(&b.hashBuilder, op.Key, rlp.RlpSerializableBytes(op.Value))
			b.nodes = append(b.nodes, b.shortNode(op.Key, ValueNode(bytes.Clone(op.Value))))
		case *opstream.OperatorExtension:
			if trace {
				fmt.Printf("EXTENSION ")
			}
			if err := b.addExtension(op.Key); err != nil {
				return nil, err
			}
		case *opstream.OperatorBranch:
			if trace {
				fmt.Printf("BRANCH ")
			}
			if err := b.addBranch(uint16(op.Mask)); err != nil {
				return nil, err
			}
		case *opstream.OperatorHash:
			if trace {
				fmt.Printf("HASH ")
			}
			b.pushHash(op.Hash, nil)
		case *opstream.OperatorCode:
			if trace {
				fmt.Printf("CODE ")
			}
			b.pushHash(keccak.Sum256(op.Code), CodeNode(bytes.Clone(op.Code)))
		case *opstream.OperatorLeafAccount:
			if trace {
				fmt.Printf("ACCOUNTLEAF(code=%v storage=%v) ", op.HasCode, op.HasStorage)
			}
			if err := b.addAccount(op); err != nil {
				return nil, err
			}
		case *opstream.OperatorEmptyRoot:
			if trace {
				fmt.Printf("EMPTYROOT ")
			}
			b.pushHash(empty.RootHash, nil)
		default:
			return nil, fmt.Errorf("unknown operand type: %T", operator)
		}
	}
	if trace {
		fmt.Printf("\n")
	}
	if len(b.nodes) == 0 {
		return New(empty.RootHash), nil
	}
	return NewInMemoryTrie(b.nodes[len(b.nodes)-1]), nil
}

type witnessTrieBuilder struct {
	hashBuilder
	nodes      []Node
	accountBuf [128]byte
}

func (b *witnessTrieBuilder) pushHash(hash common.Hash, node Node) {
	ref := trieRef{rlp.EmptyStringCode + length.Hash}
	copy(ref[1:], hash[:])
	b.stack = append(b.stack, ref)
	b.nodes = append(b.nodes, node)
}

func (b *witnessTrieBuilder) child(i int) Node {
	if n := b.nodes[i]; n != nil {
		return n
	}
	return &HashNode{hash: bytes.Clone(b.stack[i][1:])}
}

func (b *witnessTrieBuilder) topRef() nodeRef {
	ref := b.stack[len(b.stack)-1].bytes()
	if len(ref) == 1+length.Hash {
		ref = ref[1:]
	}
	var cached nodeRef
	cached.len = byte(copy(cached.data[:], ref))
	return cached
}

func (b *witnessTrieBuilder) shortNode(key []byte, child Node) *ShortNode {
	return &ShortNode{Key: bytes.Clone(key), Val: child, ref: b.topRef()}
}

func (b *witnessTrieBuilder) addExtension(key []byte) error {
	top := len(b.nodes) - 1
	if top < 0 {
		return fmt.Errorf("missing child for witness extension")
	}
	child := b.child(top)
	switch child.(type) {
	case *FullNode, *HashNode:
	default:
		return fmt.Errorf("wrong Val type for an extension: %T", child)
	}
	b.extension(key)
	b.nodes[top] = b.shortNode(key, child)
	return nil
}

func (b *witnessTrieBuilder) addBranch(mask uint16) error {
	count := bits.OnesCount16(mask)
	first := len(b.nodes) - count
	if count == 0 || first < 0 {
		return fmt.Errorf("cannot build witness branch with %d children from %d nodes", count, len(b.nodes))
	}
	node := &FullNode{}
	i := first
	for digit := range 16 {
		if mask&(1<<digit) != 0 {
			node.Children[digit] = b.child(i)
			i++
		}
	}
	b.branch(mask)
	node.ref = b.topRef()
	b.nodes = append(b.nodes[:first], node)
	return nil
}

func (b *witnessTrieBuilder) addAccount(op *opstream.OperatorLeafAccount) error {
	account := &AccountNode{Account: accounts.NewAccount(), RootCorrect: true, CodeSize: int(op.CodeSize)}
	account.Nonce = op.Nonce
	account.Balance.SetBytes(op.Balance.Bytes())
	if op.HasCode && op.HasStorage {
		first := len(b.nodes) - 2
		if first < 0 {
			return fmt.Errorf("missing code or storage for witness account")
		}
		account.Root = b.stack[first+1].hash()
		if account.Root != empty.RootHash {
			account.Storage = b.child(first + 1)
		}
		account.CodeHash = accounts.InternCodeHash(b.stack[first].hash())
		if node := b.nodes[first]; node != nil && account.CodeHash != accounts.EmptyCodeHash {
			code, ok := node.(CodeNode)
			if !ok {
				return fmt.Errorf("expected witness code, got %T", node)
			}
			account.Code = code
			account.CodeSize = len(code)
		}
		b.nodes = b.nodes[:first]
		b.stack = b.stack[:first]
	}
	value := b.accountBuf[:account.EncodingLengthForHashing()]
	account.EncodeForHashing(value)
	hashLeaf(&b.hashBuilder, op.Key, rlp.RlpEncodedBytes(value))
	b.nodes = append(b.nodes, b.shortNode(op.Key, account))
	return nil
}
