"""
Unit tests for the UPI transaction state machine.
These run in CI with no DB — pure logic tests.
"""

import pytest
from app.state_machine.transitions import (
    TERMINAL_STATES,
    VALID_TRANSITIONS,
    InvalidTransitionError,
    TerminalStateError,
    assert_transition,
    can_transition,
)


class TestCanTransition:
    def test_initiated_to_pending(self):
        assert can_transition("INITIATED", "PENDING") is True

    def test_initiated_to_reversed(self):
        assert can_transition("INITIATED", "REVERSED") is True

    def test_pending_to_deemed(self):
        assert can_transition("PENDING", "DEEMED") is True

    def test_pending_to_settled(self):
        assert can_transition("PENDING", "SETTLED") is True

    def test_deemed_to_settled(self):
        assert can_transition("DEEMED", "SETTLED") is True

    def test_deemed_to_reversed(self):
        assert can_transition("DEEMED", "REVERSED") is True

    def test_initiated_cannot_skip_to_settled(self):
        assert can_transition("INITIATED", "SETTLED") is False

    def test_initiated_cannot_skip_to_deemed(self):
        assert can_transition("INITIATED", "DEEMED") is False

    def test_settled_is_terminal(self):
        assert can_transition("SETTLED", "REVERSED") is False
        assert can_transition("SETTLED", "PENDING") is False

    def test_reversed_is_terminal(self):
        assert can_transition("REVERSED", "SETTLED") is False
        assert can_transition("REVERSED", "PENDING") is False

    def test_unknown_state_returns_false(self):
        assert can_transition("BOGUS", "PENDING") is False


class TestAssertTransition:
    def test_valid_transition_passes(self):
        # Should not raise
        assert_transition("TXN-001", "INITIATED", "PENDING")
        assert_transition("TXN-001", "PENDING", "SETTLED")
        assert_transition("TXN-001", "DEEMED", "REVERSED")

    def test_invalid_transition_raises(self):
        with pytest.raises(InvalidTransitionError) as exc:
            assert_transition("TXN-001", "INITIATED", "SETTLED")
        assert exc.value.txn_ref_id == "TXN-001"
        assert exc.value.from_state == "INITIATED"
        assert exc.value.to_state == "SETTLED"

    def test_terminal_state_raises_terminal_error(self):
        with pytest.raises(TerminalStateError):
            assert_transition("TXN-001", "SETTLED", "REVERSED")

    def test_reversed_terminal_raises(self):
        with pytest.raises(TerminalStateError):
            assert_transition("TXN-001", "REVERSED", "PENDING")

    def test_error_message_contains_allowed_transitions(self):
        with pytest.raises(InvalidTransitionError) as exc:
            assert_transition("TXN-ABC", "DEEMED", "INITIATED")
        msg = str(exc.value)
        assert "DEEMED" in msg
        assert "INITIATED" in msg


class TestTransitionTable:
    def test_all_terminal_states_have_empty_transitions(self):
        for state in TERMINAL_STATES:
            assert VALID_TRANSITIONS[state] == []

    def test_non_terminal_states_have_at_least_one_transition(self):
        non_terminal = set(VALID_TRANSITIONS) - TERMINAL_STATES
        for state in non_terminal:
            assert len(VALID_TRANSITIONS[state]) >= 1, f"{state} has no transitions"

    def test_reversed_reachable_from_all_non_terminal(self):
        non_terminal = set(VALID_TRANSITIONS) - TERMINAL_STATES
        for state in non_terminal:
            assert "REVERSED" in VALID_TRANSITIONS[state], \
                f"REVERSED not reachable from {state}"
