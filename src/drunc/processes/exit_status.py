"""
Backend-independent exit status of a managed process.

Each process lifetime manager backend subclasses ExitStatus with its own
source enum (how the exit was observed or caused) and its own interpretation
of the raw exit code. See ssh_exit_status.py for the SSH backends.
"""

from abc import ABC, abstractmethod
from enum import Enum
from typing import Optional


class ExitStatus(ABC):
    """
    Interpreted exit status of a managed process.

    Subclasses provide get_source() and _interpret_exit_code(). The base class
    handles an undetermined exit code and builds the process manager log message.
    """

    def __init__(self, raw_exit_code: Optional[int]) -> None:
        """
        Args:
            raw_exit_code: Exit code as observed by the backend, or None if it
                could not be determined.
        """
        self._raw_exit_code = raw_exit_code
        self._reported_exit_code, self._message_fragment = self._interpret()

    @abstractmethod
    def get_source(self) -> Enum:
        """Return how the exit was observed or caused (backend-specific enum)."""

    @abstractmethod
    def _interpret_exit_code(self) -> tuple[Optional[int], str]:
        """
        Interpret a raw exit code that is known (not None).

        Returns:
            (reported_exit_code, message_fragment): the exit code to report, or
            None if it is not meaningful, and a fragment completing the sentence
            "Process '<name>' ...".
        """

    def _interpret(self) -> tuple[Optional[int], str]:
        if self._raw_exit_code is None:
            return None, "exit state could not be determined"
        return self._interpret_exit_code()

    def get_raw_exit_code(self) -> Optional[int]:
        return self._raw_exit_code

    def get_reported_exit_code(self) -> Optional[int]:
        return self._reported_exit_code

    def get_process_manager_log_message(
        self,
        process_name: str,
        session: str,
        user: str,
    ) -> str:
        return (
            f"Process '{process_name}' (session: '{session}', user: '{user}') "
            f"{self._message_fragment}. "
            f"Reported exit code: {self._reported_exit_code if self._reported_exit_code is not None else 'N/A (the nature of the shutdown prevented exit code collection)'}."
        )

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}("
            f"source={self.get_source().value!r}, "
            f"raw_exit_code={self._raw_exit_code!r}, "
            f"reported_exit_code={self._reported_exit_code!r}"
            ")"
        )
