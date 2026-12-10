from __future__ import annotations

from typing import Dict, Iterable, List, Set

from .budget import MemoryBudget
from .models import RootRef


class ReferenceManager:
    """Linearizable root-to-layer reference index.

    The engine serializes mutations with one re-entrant lock. The reverse index
    makes every GC deletion re-check whether a layer is still pinned by an
    active pull, running container, or current retained tag.
    """

    def __init__(self, budget_bytes: int):
        self.budget = MemoryBudget("reference_index", budget_bytes)
        self.roots: Dict[str, RootRef] = {}
        self.layer_roots: Dict[str, Set[str]] = {}

    @staticmethod
    def root_cost(root: RootRef) -> int:
        mapping_cost = sum(48 + len(digest) + len(root.root_id) for digest in root.layer_digests)
        return root.estimated_bytes() + mapping_cost

    def add(self, root: RootRef) -> None:
        if root.root_id in self.roots:
            raise ValueError(f"reference root already exists: {root.root_id}")
        cost = self.root_cost(root)
        self.budget.reserve(cost)
        self.roots[root.root_id] = root
        for digest in root.layer_digests:
            self.layer_roots.setdefault(digest, set()).add(root.root_id)

    def replace(self, root: RootRef) -> None:
        old = self.roots.get(root.root_id)
        if old is not None:
            new_cost = self.root_cost(root)
            self.budget.reserve(new_cost)
            try:
                self._remove_mappings(old)
                self.budget.release(self.root_cost(old))
                self.roots.pop(root.root_id, None)
                self.roots[root.root_id] = root
                for digest in root.layer_digests:
                    self.layer_roots.setdefault(digest, set()).add(root.root_id)
            except Exception:
                self.budget.release(new_cost)
                raise
            return
        self.add(root)

    def remove(self, root_id: str) -> None:
        root = self.roots.pop(root_id, None)
        if root is None:
            return
        self._remove_mappings(root)
        self.budget.release(self.root_cost(root))

    def _remove_mappings(self, root: RootRef) -> None:
        for digest in root.layer_digests:
            owners = self.layer_roots.get(digest)
            if owners is None:
                continue
            owners.discard(root.root_id)
            if not owners:
                self.layer_roots.pop(digest, None)

    def owners(self, digest: str) -> Set[str]:
        return set(self.layer_roots.get(digest, set()))

    def is_referenced(self, digest: str) -> bool:
        return bool(self.layer_roots.get(digest))

    def live_layers(self) -> Set[str]:
        return set(self.layer_roots.keys())

    def root_count(self) -> int:
        return len(self.roots)

    def memory_snapshot(self) -> dict:
        snapshot = self.budget.snapshot()
        snapshot["roots"] = len(self.roots)
        snapshot["layer_mappings"] = sum(len(owners) for owners in self.layer_roots.values())
        return snapshot

    def validate_closure(self, layers: Dict[str, object], required_state: Iterable[str]) -> List[str]:
        allowed = set(required_state)
        errors: List[str] = []
        for root in self.roots.values():
            for digest in root.layer_digests:
                layer = layers.get(digest)
                if layer is None:
                    errors.append(f"root {root.root_id} references missing layer {digest}")
                elif getattr(layer.state, "value", layer.state) not in allowed:
                    errors.append(
                        f"root {root.root_id} references unusable layer {digest} "
                        f"state={getattr(layer.state, 'value', layer.state)}"
                    )
        return errors
