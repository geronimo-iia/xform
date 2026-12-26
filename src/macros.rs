//! Ergonomic composite construction macros: `sequence!`, `reactive_sequence!`, `selector!`,
//! `reactive_selector!`, and `parallel!`.

/// Construct a [`Sequence`](crate::composite::Sequence) without manual `vec![Box::new(...)]`
/// boilerplate.
///
/// ```
/// use xform::prelude::*;
///
/// let mut tree: Sequence<i32, ()> = sequence![
///     condition(|x: &i32| *x > 0),
///     AlwaysSucceed::new(),
/// ];
/// assert_eq!(tree.step((), 5), Outcome::Success(()));
/// ```
#[macro_export]
macro_rules! sequence {
    () => {
        $crate::composite::Sequence::new($crate::__private::Vec::new())
    };
    ($($child:expr),+ $(,)?) => {
        $crate::composite::Sequence::new($crate::__private::vec![
            $($crate::__private::Box::new($child) as $crate::__private::Box<dyn $crate::node::DynNode<_, _>>),+
        ])
    };
}

/// Construct a [`ReactiveSequence`](crate::composite::ReactiveSequence) without manual
/// `vec![Box::new(...)]` boilerplate.
///
/// ```
/// use xform::prelude::*;
///
/// let mut tree: ReactiveSequence<i32, ()> = reactive_sequence![
///     condition(|x: &i32| *x > 0),
///     Wait::new(1),
/// ];
/// assert_eq!(tree.step((), 1), Outcome::Running(()));
/// assert_eq!(tree.step((), -1), Outcome::Failure(()));
/// ```
#[macro_export]
macro_rules! reactive_sequence {
    () => {
        $crate::composite::ReactiveSequence::new($crate::__private::Vec::new())
    };
    ($($child:expr),+ $(,)?) => {
        $crate::composite::ReactiveSequence::new($crate::__private::vec![
            $($crate::__private::Box::new($child) as $crate::__private::Box<dyn $crate::node::DynNode<_, _>>),+
        ])
    };
}

/// Construct a [`Selector`](crate::composite::Selector) without manual `vec![Box::new(...)]`
/// boilerplate.
///
/// ```
/// use xform::prelude::*;
///
/// let mut tree: Selector<i32, ()> = selector![
///     condition(|x: &i32| *x > 10),
///     AlwaysSucceed::new(),
/// ];
/// assert_eq!(tree.step((), 3), Outcome::Success(()));
/// ```
#[macro_export]
macro_rules! selector {
    () => {
        $crate::composite::Selector::new($crate::__private::Vec::new())
    };
    ($($child:expr),+ $(,)?) => {
        $crate::composite::Selector::new($crate::__private::vec![
            $($crate::__private::Box::new($child) as $crate::__private::Box<dyn $crate::node::DynNode<_, _>>),+
        ])
    };
}

/// Construct a [`ReactiveSelector`](crate::composite::ReactiveSelector) without manual
/// `vec![Box::new(...)]` boilerplate.
///
/// ```
/// use xform::prelude::*;
///
/// let mut tree: ReactiveSelector<i32, ()> = reactive_selector![
///     condition(|x: &i32| *x > 10),
///     Wait::new(1),
/// ];
/// assert_eq!(tree.step((), 1), Outcome::Running(()));
/// assert_eq!(tree.step((), 20), Outcome::Success(()));
/// ```
#[macro_export]
macro_rules! reactive_selector {
    () => {
        $crate::composite::ReactiveSelector::new($crate::__private::Vec::new())
    };
    ($($child:expr),+ $(,)?) => {
        $crate::composite::ReactiveSelector::new($crate::__private::vec![
            $($crate::__private::Box::new($child) as $crate::__private::Box<dyn $crate::node::DynNode<_, _>>),+
        ])
    };
}

/// Construct a [`Parallel`](crate::composite::Parallel) node with a [`ParallelPolicy`](crate::node::ParallelPolicy)
/// and heterogeneous children without manual `vec![Box::new(...)]` boilerplate.
///
/// ```
/// use xform::prelude::*;
///
/// let mut tree: Parallel<i32, ()> = parallel![
///     ParallelPolicy::RequireAll;
///     condition(|x: &i32| *x > 0),
///     AlwaysSucceed::new(),
/// ];
/// let states = tree.init();
/// assert_eq!(tree.step(states, 1), Outcome::Success(vec![(), ()]));
/// ```
#[macro_export]
macro_rules! parallel {
    ($policy:expr $(;)?) => {
        $crate::composite::Parallel::new($crate::__private::Vec::new(), $policy)
    };
    ($policy:expr; $($child:expr),+ $(,)?) => {
        $crate::composite::Parallel::new(
            $crate::__private::vec![
                $($crate::__private::Box::new($child) as $crate::__private::Box<dyn $crate::node::DynNode<_, _>>),+
            ],
            $policy,
        )
    };
}
