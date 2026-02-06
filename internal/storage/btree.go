package storage

import (
	"encoding/binary"
	"io"
)

// BTree is a didactic implementation of a B-tree used as an index for SSTables.
// It allows for O(log N) lookups instead of linear search.
type BTree struct {
	root *bTreeNode
	t    int // Minimum degree (defines the range for number of keys)
}

type bTreeNode struct {
	leaf   bool
	keys   []string
	values []int // Indices to the record array in the SSTable
	child  []*bTreeNode
}

// B-tree Persistence format:
// T (4 bytes)
// Root (node)

// Node format:
// Leaf (1 byte)
// NumKeys (4 bytes)
// Keys: [Len(4) | String]*NumKeys
// Values: [Int(4)]*NumKeys
// Children: [Node]*NumChildren (if !leaf)

// NewBTree creates a new B-tree with a minimum degree t.
func NewBTree(t int) *BTree {
	return &BTree{
		t:    t,
		root: &bTreeNode{leaf: true},
	}
}

// Search lookups a key in the B-tree and returns the index in the SSTable records.
func (bt *BTree) Search(key string) (int, bool) {
	return bt.root.search(key)
}

func (n *bTreeNode) search(key string) (int, bool) {
	i := 0
	for i < len(n.keys) && key > n.keys[i] {
		i++
	}

	if i < len(n.keys) && key == n.keys[i] {
		return n.values[i], true
	}

	if n.leaf {
		return -1, false
	}

	return n.child[i].search(key)
}

// Insert adds a key and its corresponding index to the B-tree.
func (bt *BTree) Insert(key string, value int) {
	root := bt.root
	// If root is full, the tree grows in height
	if len(root.keys) == 2*bt.t-1 {
		newRoot := &bTreeNode{leaf: false}
		newRoot.child = append(newRoot.child, root)
		bt.splitChild(newRoot, 0)
		bt.root = newRoot
		bt.insertNonFull(newRoot, key, value)
	} else {
		bt.insertNonFull(root, key, value)
	}
}

func (bt *BTree) insertNonFull(n *bTreeNode, key string, value int) {
	i := len(n.keys) - 1
	if n.leaf {
		// Expand slices
		n.keys = append(n.keys, "")
		n.values = append(n.values, 0)
		// Shift keys to the right to maintain order
		for i >= 0 && key < n.keys[i] {
			n.keys[i+1] = n.keys[i]
			n.values[i+1] = n.values[i]
			i--
		}
		n.keys[i+1] = key
		n.values[i+1] = value
	} else {
		// Find child which is going to have the new key
		for i >= 0 && key < n.keys[i] {
			i--
		}
		i++
		// If the child is full, split it
		if len(n.child[i].keys) == 2*bt.t-1 {
			bt.splitChild(n, i)
			if key > n.keys[i] {
				i++
			}
		}
		bt.insertNonFull(n.child[i], key, value)
	}
}

func (bt *BTree) splitChild(parent *bTreeNode, i int) {
	t := bt.t
	fullNode := parent.child[i]
	newNode := &bTreeNode{leaf: fullNode.leaf}

	// Move the median key from the full node up to the parent
	midKey := fullNode.keys[t-1]
	midVal := fullNode.values[t-1]

	parent.keys = append(parent.keys, "")
	copy(parent.keys[i+1:], parent.keys[i:])
	parent.keys[i] = midKey

	parent.values = append(parent.values, 0)
	copy(parent.values[i+1:], parent.values[i:])
	parent.values[i] = midVal

	parent.child = append(parent.child, nil)
	copy(parent.child[i+2:], parent.child[i+1:])
	parent.child[i+1] = newNode

	// New node takes the right half of the split node's keys
	newNode.keys = append(newNode.keys, fullNode.keys[t:]...)
	newNode.values = append(newNode.values, fullNode.values[t:]...)
	if !fullNode.leaf {
		newNode.child = append(newNode.child, fullNode.child[t:]...)
	}

	// Full node retains the left half
	fullNode.keys = fullNode.keys[:t-1]
	fullNode.values = fullNode.values[:t-1]
	if !fullNode.leaf {
		fullNode.child = fullNode.child[:t]
	}
}

func (bt *BTree) Save(w io.Writer) error {
	if err := binary.Write(w, binary.LittleEndian, int32(bt.t)); err != nil {
		return err
	}
	return bt.root.save(w)
}

func (n *bTreeNode) save(w io.Writer) error {
	leafByte := byte(0)
	if n.leaf {
		leafByte = 1
	}
	if err := binary.Write(w, binary.LittleEndian, leafByte); err != nil {
		return err
	}

	numKeys := int32(len(n.keys))
	if err := binary.Write(w, binary.LittleEndian, numKeys); err != nil {
		return err
	}

	for _, k := range n.keys {
		bytes := []byte(k)
		if err := binary.Write(w, binary.LittleEndian, int32(len(bytes))); err != nil {
			return err
		}
		if _, err := w.Write(bytes); err != nil {
			return err
		}
	}

	for _, v := range n.values {
		if err := binary.Write(w, binary.LittleEndian, int32(v)); err != nil {
			return err
		}
	}

	if !n.leaf {
		for _, c := range n.child {
			if err := c.save(w); err != nil {
				return err
			}
		}
	}

	return nil
}

func LoadBTree(r io.Reader) (*BTree, error) {
	var t int32
	if err := binary.Read(r, binary.LittleEndian, &t); err != nil {
		return nil, err
	}

	bt := &BTree{t: int(t)}
	root, err := loadNode(r)
	if err != nil {
		return nil, err
	}
	bt.root = root
	return bt, nil
}

func loadNode(r io.Reader) (*bTreeNode, error) {
	var leafByte byte
	if err := binary.Read(r, binary.LittleEndian, &leafByte); err != nil {
		return nil, err
	}

	var numKeys int32
	if err := binary.Read(r, binary.LittleEndian, &numKeys); err != nil {
		return nil, err
	}

	n := &bTreeNode{
		leaf:   leafByte == 1,
		keys:   make([]string, numKeys),
		values: make([]int, numKeys),
	}

	for i := 0; i < int(numKeys); i++ {
		var kLen int32
		if err := binary.Read(r, binary.LittleEndian, &kLen); err != nil {
			return nil, err
		}
		kBytes := make([]byte, kLen)
		if _, err := io.ReadFull(r, kBytes); err != nil {
			return nil, err
		}
		n.keys[i] = string(kBytes)
	}

	for i := 0; i < int(numKeys); i++ {
		var v int32
		if err := binary.Read(r, binary.LittleEndian, &v); err != nil {
			return nil, err
		}
		n.values[i] = int(v)
	}

	if !n.leaf {
		n.child = make([]*bTreeNode, numKeys+1)
		for i := 0; i < int(numKeys)+1; i++ {
			c, err := loadNode(r)
			if err != nil {
				return nil, err
			}
			n.child[i] = c
		}
	}

	return n, nil
}
