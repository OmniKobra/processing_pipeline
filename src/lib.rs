use std::{
    any::Any,
    fmt::{Debug, Formatter},
    marker::PhantomData,
};

trait Describable: Debug {
    fn describe(&self) -> String;
}

struct DataPacket<T>(T);
enum PacketStatus<T> {
    Success(DataPacket<T>),
    FilteredOut,
}

trait Processor: Describable + Any + 'static {
    type Input;
    type Output;
    fn process(&mut self, input: Self::Input) -> PacketStatus<Self::Output>;
}

struct TransformerNode<F, In, Out>
where
    F: FnMut(In) -> Option<DataPacket<Out>> + 'static,
    In: 'static,
    Out: 'static,
{
    handler: F,
    marker: PhantomData<(In, Out)>,
}
impl<F, In, Out> Debug for TransformerNode<F, In, Out>
where
    F: FnMut(In) -> Option<DataPacket<Out>>,
{
    fn fmt(&self, _: &mut Formatter<'_>) -> std::fmt::Result {
        Ok(())
    }
}

impl<F, In, Out> Describable for TransformerNode<F, In, Out>
where
    F: FnMut(In) -> Option<DataPacket<Out>>,
{
    fn describe(&self) -> String {
        "TransformerNode".into()
    }
}

impl<F, In, Out> Processor for TransformerNode<F, In, Out>
where
    F: FnMut(In) -> Option<DataPacket<Out>>,
{
    type Input = In;
    type Output = Out;
    fn process(&mut self, input: Self::Input) -> PacketStatus<Self::Output> {
        let Some(ps) = (&mut self.handler)(input) else {
            return PacketStatus::FilteredOut;
        };
        return PacketStatus::Success(ps);
    }
}

struct FilterNode<T>
where
    T: 'static,
{
    handler: Box<dyn Fn(&T) -> bool>,
}

impl<T> FilterNode<T>
where
    T: 'static,
{
    pub fn new<F: Fn(&T) -> bool + 'static>(f: F) -> Self {
        Self {
            handler: Box::new(f),
        }
    }
    pub fn update_predicate<F: Fn(&T) -> bool + 'static>(&mut self, new_predicate: F) {
        self.handler = Box::new(new_predicate);
    }
}

impl<T> Debug for FilterNode<T>
where
    T: 'static,
{
    fn fmt(&self, _: &mut Formatter<'_>) -> std::fmt::Result {
        Ok(())
    }
}
impl<T> Describable for FilterNode<T>
where
    T: 'static,
{
    fn describe(&self) -> String {
        "FilterNode".into()
    }
}

impl<T> Processor for FilterNode<T>
where
    T: 'static,
{
    type Input = T;
    type Output = T;
    fn process(&mut self, input: Self::Input) -> PacketStatus<Self::Output> {
        if (self.handler)(&input) {
            return PacketStatus::Success(DataPacket(input));
        }
        PacketStatus::FilteredOut
    }
}

struct AggregatorNode<T> {
    results: Vec<T>,
}

impl<T> AggregatorNode<T> {
    pub fn results(&self) -> &[T] {
        &self.results
    }
}

impl<T> Debug for AggregatorNode<T> {
    fn fmt(&self, _: &mut Formatter<'_>) -> std::fmt::Result {
        Ok(())
    }
}
impl<T> Describable for AggregatorNode<T> {
    fn describe(&self) -> String {
        "AggregatorNode".into()
    }
}

impl<T: Clone + 'static> Processor for AggregatorNode<T> {
    type Input = T;
    type Output = ();
    fn process(&mut self, input: Self::Input) -> PacketStatus<Self::Output> {
        self.results.push(input.clone());
        PacketStatus::FilteredOut
    }
}

trait PipelineInfo {
    fn print_summary(&self);
}

impl<In, Out> PipelineInfo for [Box<dyn Processor<Input = In, Output = Out>>] {
    fn print_summary(&self) {
        println!("Pipeline summary ({} nodes):", self.len());
        for (i, node) in self.iter().enumerate() {
            println!("  {}: {}", i, node.describe());
        }
    }
}

fn find_and_update_filter<'a, T>(
    pipeline: &mut [Box<dyn Processor<Input = T, Output = T>>],
    new_predicate: impl Fn(&T) -> bool + 'static,
) -> bool
where
    T: 'static,
{
    for p in pipeline.iter_mut() {
        let any: &mut dyn Any = &mut **p;
        if let Some(filter) = any.downcast_mut::<FilterNode<T>>() {
            filter.update_predicate(new_predicate);
            return true;
        };
    }
    false
}
