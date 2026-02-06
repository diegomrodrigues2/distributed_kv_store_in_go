package storage

import (
	"sync"

	"github.com/diegomrodrigues2/my_own_aws/dkv_store/internal/models"
)

type Color bool

const (
	Red   Color = true
	Black Color = false
)

type Node struct {
	Record models.Record
	Left   *Node
	Right  *Node
	Parent *Node
	Color  Color
}

type RedBlackTree struct {
	Root *Node
	Size int
	mu   sync.RWMutex
}

func NewRedBlackTree() *RedBlackTree {
	return &RedBlackTree{}
}

func (t *RedBlackTree) Put(record models.Record) {
	t.mu.Lock()
	defer t.mu.Unlock()

	// Basic BST insert first
	newNode := &Node{Record: record, Color: Red}
	if t.Root == nil {
		t.Root = newNode
		t.Root.Color = Black
		t.Size++
		return
	}

	curr := t.Root
	var parent *Node
	for curr != nil {
		parent = curr
		if record.Key < curr.Record.Key {
			curr = curr.Left
		} else if record.Key > curr.Record.Key {
			curr = curr.Right
		} else {
			// Update existing
			curr.Record = record
			return
		}
	}

	newNode.Parent = parent
	if record.Key < parent.Record.Key {
		parent.Left = newNode
	} else {
		parent.Right = newNode
	}
	t.Size++

	t.fixInsert(newNode)
}

func (t *RedBlackTree) Get(key string) (models.Record, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	curr := t.Root
	for curr != nil {
		if key == curr.Record.Key {
			return curr.Record, true
		} else if key < curr.Record.Key {
			curr = curr.Left
		} else {
			curr = curr.Right
		}
	}
	return models.Record{}, false
}

func (t *RedBlackTree) fixInsert(n *Node) {
	for n != t.Root && n.Parent.Color == Red {
		if n.Parent == n.Parent.Parent.Left {
			uncle := n.Parent.Parent.Right
			if uncle != nil && uncle.Color == Red {
				n.Parent.Color = Black
				uncle.Color = Black
				n.Parent.Parent.Color = Red
				n = n.Parent.Parent
			} else {
				if n == n.Parent.Right {
					n = n.Parent
					t.rotateLeft(n)
				}
				n.Parent.Color = Black
				n.Parent.Parent.Color = Red
				t.rotateRight(n.Parent.Parent)
			}
		} else {
			uncle := n.Parent.Parent.Left
			if uncle != nil && uncle.Color == Red {
				n.Parent.Color = Black
				uncle.Color = Black
				n.Parent.Parent.Color = Red
				n = n.Parent.Parent
			} else {
				if n == n.Parent.Left {
					n = n.Parent
					t.rotateRight(n)
				}
				n.Parent.Color = Black
				n.Parent.Parent.Color = Red
				t.rotateLeft(n.Parent.Parent)
			}
		}
	}
	t.Root.Color = Black
}

func (t *RedBlackTree) rotateLeft(x *Node) {
	y := x.Right
	x.Right = y.Left
	if y.Left != nil {
		y.Left.Parent = x
	}
	y.Parent = x.Parent
	if x.Parent == nil {
		t.Root = y
	} else if x == x.Parent.Left {
		x.Parent.Left = y
	} else {
		x.Parent.Right = y
	}
	y.Left = x
	x.Parent = y
}

func (t *RedBlackTree) rotateRight(y *Node) {
	x := y.Left
	y.Left = x.Right
	if x.Right != nil {
		x.Right.Parent = y
	}
	x.Parent = y.Parent
	if y.Parent == nil {
		t.Root = x
	} else if y == y.Parent.Right {
		y.Parent.Right = x
	} else {
		y.Parent.Left = x
	}
	x.Right = y
	y.Parent = x
}

func (t *RedBlackTree) ToSortedList() []models.Record {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var list []models.Record
	t.inOrder(t.Root, &list)
	return list
}

func (t *RedBlackTree) inOrder(n *Node, list *[]models.Record) {
	if n == nil {
		return
	}
	t.inOrder(n.Left, list)
	*list = append(*list, n.Record)
	t.inOrder(n.Right, list)
}
