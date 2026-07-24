import numpy as np

from datagen.rng import RngFactory


def draws(gen, n=10):
    return list(gen.random(n))


def test_same_name_same_sequence():
    f = RngFactory(seed=123)
    assert draws(f.stream("personas")) == draws(f.stream("personas"))


def test_different_names_are_independent():
    f = RngFactory(seed=123)
    assert draws(f.stream("personas")) != draws(f.stream("scenarios"))


def test_same_seed_across_factories():
    a, b = RngFactory(seed=5), RngFactory(seed=5)
    assert draws(a.stream("x")) == draws(b.stream("x"))


def test_different_seeds_differ():
    a, b = RngFactory(seed=5), RngFactory(seed=6)
    assert draws(a.stream("x")) != draws(b.stream("x"))


def test_stream_order_does_not_matter():
    a = RngFactory(seed=9)
    first_then_second = (draws(a.stream("one")), draws(a.stream("two")))
    b = RngFactory(seed=9)
    second_then_first = (draws(b.stream("two")), draws(b.stream("one")))
    assert first_then_second == (second_then_first[1], second_then_first[0])


def test_returns_numpy_generator():
    assert isinstance(RngFactory(seed=1).stream("x"), np.random.Generator)
