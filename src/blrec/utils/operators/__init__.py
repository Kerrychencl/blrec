from typing import Callable, Optional, TypeVar

from reactivex import Observable, abc
from reactivex.disposable import CompositeDisposable, Disposable, SerialDisposable

from .observe_on import observe_on_new_thread
from .replace import replace
from .retry import retry

__all__ = ('replace', 'retry', 'observe_on_new_thread', 'pipe_operator')

_T = TypeVar('_T')


def pipe_operator(
    source: Observable[_T],
    on_next: Optional[Callable[[abc.ObserverBase[_T], _T], None]] = None,
    *,
    on_error: Optional[Callable[[abc.ObserverBase[_T], Exception], None]] = None,
    on_completed: Optional[Callable[[abc.ObserverBase[_T]], None]] = None,
    on_subscribe: Optional[Callable[[], None]] = None,
    on_dispose: Optional[Callable[[], None]] = None,
) -> Observable[_T]:
    def subscribe(
        observer: abc.ObserverBase[_T],
        scheduler: Optional[abc.SchedulerBase] = None,
    ) -> abc.DisposableBase:
        if on_subscribe is not None:
            on_subscribe()
        sub = SerialDisposable()
        sub.disposable = source.subscribe(
            (lambda x: on_next(observer, x)) if on_next else observer.on_next,
            (lambda e: on_error(observer, e)) if on_error else observer.on_error,
            (lambda: on_completed(observer)) if on_completed else observer.on_completed,
            scheduler=scheduler,
        )
        return CompositeDisposable(sub, Disposable(on_dispose)) if on_dispose else sub

    return Observable(subscribe)
