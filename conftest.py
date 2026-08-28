"""
Root conftest: ensures the project root is on ``sys.path`` so tests can import
top-level modules such as ``database``, ``utils`` and the service packages.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
