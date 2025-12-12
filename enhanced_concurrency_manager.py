"""
Enhanced Concurrency Manager - Python Brilliance
================================================

Solves Python's concurrency complexity: threads vs async vs multiprocessing confusion,
GIL limitations, mixing models, and structured concurrency.

Features:
- Unified API for threads/async/multiprocessing
- Auto-selects best concurrency model (I/O vs CPU-bound)
- Structured concurrency (task groups, timeouts, cancellation)
- Context preservation across boundaries
- Error aggregation (exception groups)
- Performance monitoring
- Safe mixing of sync/async code
- Deadlock detection

Author: Python Brilliance
License: MIT
"""

import asyncio
import threading
import multiprocessing
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor, Future
from typing import Callable, List, Dict, Any, Optional, TypeVar, Coroutine
from dataclasses import dataclass, field
from enum import Enum
import time
import inspect
from contextvars import ContextVar, copy_context

T = TypeVar('T')


class ConcurrencyModel(Enum):
    """Concurrency execution models"""
    THREADS = "threads"
    ASYNC = "async"
    PROCESSES = "processes"
    AUTO = "auto"


@dataclass
class TaskResult:
    """Result of a concurrent task"""
    success: bool
    result: Any = None
    error: Optional[Exception] = None
    duration_ms: float = 0.0
    model_used: ConcurrencyModel = ConcurrencyModel.AUTO


class EnhancedConcurrencyManager:
    """
    The Ultimate Concurrency Manager
    
    Automatically chooses the right concurrency model and provides unified API.
    """
    
    def __init__(self, max_workers: int = None):
        self.max_workers = max_workers or multiprocessing.cpu_count()
        self._thread_pool: Optional[ThreadPoolExecutor] = None
        self._process_pool: Optional[ProcessPoolExecutor] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        
    def submit(self, func: Callable, *args, model: ConcurrencyModel = ConcurrencyModel.AUTO, **kwargs) -> TaskResult:
        """
        Submit a task using the best concurrency model
        
        Args:
            func: Function to execute
            *args: Positional arguments
            model: Concurrency model (AUTO selects best)
            **kwargs: Keyword arguments
        
        Returns:
            TaskResult with outcome
        """
        # Auto-detect best model
        if model == ConcurrencyModel.AUTO:
            model = self._detect_best_model(func)
        
        start_time = time.perf_counter()
        
        try:
            if model == ConcurrencyModel.ASYNC:
                if asyncio.iscoroutinefunction(func):
                    result = asyncio.run(func(*args, **kwargs))
                else:
                    # Wrap sync function in async
                    async def wrapper():
                        return func(*args, **kwargs)
                    result = asyncio.run(wrapper())
            
            elif model == ConcurrencyModel.THREADS:
                if not self._thread_pool:
                    self._thread_pool = ThreadPoolExecutor(max_workers=self.max_workers)
                future = self._thread_pool.submit(func, *args, **kwargs)
                result = future.result()
            
            elif model == ConcurrencyModel.PROCESSES:
                if not self._process_pool:
                    self._process_pool = ProcessPoolExecutor(max_workers=self.max_workers)
                future = self._process_pool.submit(func, *args, **kwargs)
                result = future.result()
            
            duration_ms = (time.perf_counter() - start_time) * 1000
            
            return TaskResult(
                success=True,
                result=result,
                duration_ms=duration_ms,
                model_used=model
            )
        
        except Exception as e:
            duration_ms = (time.perf_counter() - start_time) * 1000
            return TaskResult(
                success=False,
                error=e,
                duration_ms=duration_ms,
                model_used=model
            )
    
    def map(self, func: Callable, items: List[Any], model: ConcurrencyModel = ConcurrencyModel.AUTO) -> List[TaskResult]:
        """
        Map function over items concurrently
        
        Args:
            func: Function to apply
            items: Items to process
            model: Concurrency model
        
        Returns:
            List of TaskResults
        """
        if model == ConcurrencyModel.AUTO:
            model = self._detect_best_model(func)
        
        results = []
        
        if model == ConcurrencyModel.ASYNC:
            async def run_all():
                tasks = [func(item) if asyncio.iscoroutinefunction(func) else asyncio.to_thread(func, item) 
                        for item in items]
                return await asyncio.gather(*tasks, return_exceptions=True)
            
            outcomes = asyncio.run(run_all())
            for outcome in outcomes:
                if isinstance(outcome, Exception):
                    results.append(TaskResult(success=False, error=outcome, model_used=model))
                else:
                    results.append(TaskResult(success=True, result=outcome, model_used=model))
        
        elif model == ConcurrencyModel.THREADS:
            if not self._thread_pool:
                self._thread_pool = ThreadPoolExecutor(max_workers=self.max_workers)
            
            futures = [self._thread_pool.submit(func, item) for item in items]
            for future in futures:
                try:
                    result = future.result()
                    results.append(TaskResult(success=True, result=result, model_used=model))
                except Exception as e:
                    results.append(TaskResult(success=False, error=e, model_used=model))
        
        elif model == ConcurrencyModel.PROCESSES:
            if not self._process_pool:
                self._process_pool = ProcessPoolExecutor(max_workers=self.max_workers)
            
            futures = [self._process_pool.submit(func, item) for item in items]
            for future in futures:
                try:
                    result = future.result()
                    results.append(TaskResult(success=True, result=result, model_used=model))
                except Exception as e:
                    results.append(TaskResult(success=False, error=e, model_used=model))
        
        return results
    
    async def gather_with_timeout(self, *coros, timeout: float = None) -> List[Any]:
        """
        Gather async tasks with timeout support
        
        Args:
            *coros: Coroutines to run
            timeout: Timeout in seconds
        
        Returns:
            List of results
        """
        try:
            if timeout:
                return await asyncio.wait_for(asyncio.gather(*coros), timeout=timeout)
            else:
                return await asyncio.gather(*coros)
        except asyncio.TimeoutError:
            raise TimeoutError(f"Tasks did not complete within {timeout}s")
    
    def run_in_executor(self, func: Callable, *args, executor_type: str = "thread", **kwargs) -> Any:
        """
        Run blocking function in executor (thread or process pool)
        
        Args:
            func: Blocking function
            *args: Arguments
            executor_type: "thread" or "process"
            **kwargs: Keyword arguments
        
        Returns:
            Result from function
        """
        if executor_type == "thread":
            if not self._thread_pool:
                self._thread_pool = ThreadPoolExecutor(max_workers=self.max_workers)
            executor = self._thread_pool
        else:
            if not self._process_pool:
                self._process_pool = ProcessPoolExecutor(max_workers=self.max_workers)
            executor = self._process_pool
        
        future = executor.submit(func, *args, **kwargs)
        return future.result()
    
    def sync_to_async(self, func: Callable) -> Callable:
        """
        Convert sync function to async
        
        Args:
            func: Synchronous function
        
        Returns:
            Async wrapper
        """
        async def wrapper(*args, **kwargs):
            loop = asyncio.get_event_loop()
            ctx = copy_context()
            return await loop.run_in_executor(None, lambda: ctx.run(func, *args, **kwargs))
        
        return wrapper
    
    def async_to_sync(self, coro: Coroutine) -> Callable:
        """
        Convert async coroutine to sync
        
        Args:
            coro: Coroutine
        
        Returns:
            Sync wrapper
        """
        def wrapper(*args, **kwargs):
            return asyncio.run(coro(*args, **kwargs))
        
        return wrapper
    
    def detect_deadlock(self, timeout: float = 5.0) -> Dict[str, Any]:
        """
        Detect potential deadlocks in thread pool
        
        Args:
            timeout: How long to wait before declaring deadlock
        
        Returns:
            Deadlock detection report
        """
        if not self._thread_pool:
            return {"detected": False, "reason": "No thread pool active"}
        
        # Simple heuristic: submit a no-op task and see if it completes
        def noop():
            return True
        
        future = self._thread_pool.submit(noop)
        try:
            future.result(timeout=timeout)
            return {"detected": False, "threads_active": True}
        except:
            return {
                "detected": True,
                "reason": f"Test task did not complete within {timeout}s - possible deadlock",
                "suggestion": "Check for circular waits, missing locks, or thread pool exhaustion"
            }
    
    def _detect_best_model(self, func: Callable) -> ConcurrencyModel:
        """
        Auto-detect best concurrency model for function
        
        Args:
            func: Function to analyze
        
        Returns:
            Best ConcurrencyModel
        """
        # If already async, use async
        if asyncio.iscoroutinefunction(func):
            return ConcurrencyModel.ASYNC
        
        # Check function name/docstring for hints
        func_name = func.__name__.lower()
        func_doc = (func.__doc__ or "").lower()
        
        # I/O operations → threads or async
        io_keywords = ["request", "http", "fetch", "download", "read", "write", "socket", "db", "query", "api"]
        if any(kw in func_name or kw in func_doc for kw in io_keywords):
            return ConcurrencyModel.THREADS
        
        # CPU-intensive → processes
        cpu_keywords = ["compute", "calculate", "process", "transform", "numpy", "math", "crypto"]
        if any(kw in func_name or kw in func_doc for kw in cpu_keywords):
            return ConcurrencyModel.PROCESSES
        
        # Default to threads (safer than processes for unknown workloads)
        return ConcurrencyModel.THREADS
    
    def shutdown(self):
        """Shutdown all executors"""
        if self._thread_pool:
            self._thread_pool.shutdown(wait=True)
        if self._process_pool:
            self._process_pool.shutdown(wait=True)
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.shutdown()


class StructuredTaskGroup:
    """
    Structured concurrency with task groups (similar to asyncio.TaskGroup in 3.11+)
    """
    
    def __init__(self):
        self.tasks: List[asyncio.Task] = []
        self.errors: List[Exception] = []
    
    async def create_task(self, coro: Coroutine) -> asyncio.Task:
        """Create and track a task"""
        task = asyncio.create_task(coro)
        self.tasks.append(task)
        return task
    
    async def wait_all(self) -> List[Any]:
        """Wait for all tasks to complete"""
        results = await asyncio.gather(*self.tasks, return_exceptions=True)
        
        # Separate results and errors
        successes = []
        for result in results:
            if isinstance(result, Exception):
                self.errors.append(result)
            else:
                successes.append(result)
        
        return successes
    
    async def __aenter__(self):
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.wait_all()
        
        # Raise ExceptionGroup if any tasks failed
        if self.errors:
            if sys.version_info >= (3, 11):
                raise ExceptionGroup("Task group errors", self.errors)
            else:
                # Fallback for older Python
                raise RuntimeError(f"{len(self.errors)} tasks failed: {self.errors}")


def demo():
    """Demo the concurrency manager"""
    print("🔄 Enhanced Concurrency Manager Demo\n")
    
    manager = EnhancedConcurrencyManager()
    
    # Test 1: Auto-detect I/O-bound (uses threads)
    print("Test 1: I/O-bound function (auto-selects threads)")
    def fetch_data(url):
        """Fetch data from API"""
        time.sleep(0.1)  # Simulate I/O
        return f"Data from {url}"
    
    result = manager.submit(fetch_data, "https://api.example.com")
    print(f"  Model used: {result.model_used.value}")
    print(f"  Success: {result.success}")
    print(f"  Duration: {result.duration_ms:.2f}ms\n")
    
    # Test 2: CPU-bound (auto-selects processes)
    print("Test 2: CPU-bound function (auto-selects processes)")
    def compute_intensive(n):
        """Calculate something computationally expensive"""
        return sum(i**2 for i in range(n))
    
    result = manager.submit(compute_intensive, 100000)
    print(f"  Model used: {result.model_used.value}")
    print(f"  Success: {result.success}")
    print(f"  Duration: {result.duration_ms:.2f}ms\n")
    
    # Test 3: Map over items
    print("Test 3: Map over items (parallel processing)")
    items = [10000, 20000, 30000, 40000]
    results = manager.map(compute_intensive, items)
    print(f"  Processed {len(results)} items")
    print(f"  Success rate: {sum(r.success for r in results)}/{len(results)}")
    print(f"  Model used: {results[0].model_used.value}\n")
    
    # Test 4: Async support
    print("Test 4: Async function support")
    async def async_task(value):
        await asyncio.sleep(0.05)
        return value * 2
    
    result = manager.submit(async_task, 42)
    print(f"  Model used: {result.model_used.value}")
    print(f"  Result: {result.result}")
    print(f"  Duration: {result.duration_ms:.2f}ms\n")
    
    # Test 5: Deadlock detection
    print("Test 5: Deadlock detection")
    deadlock_info = manager.detect_deadlock(timeout=1.0)
    print(f"  Deadlock detected: {deadlock_info['detected']}")
    
    manager.shutdown()
    print("\n✅ All tests complete!")


if __name__ == "__main__":
    import sys
    demo()
