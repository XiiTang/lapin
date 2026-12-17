/// Options structs for every AMQP method that accepts flag arguments.
pub mod options {
  use super::*;

  {{#each protocol.classes as |class| ~}}
  {{#each class.methods as |method| ~}}
  {{#unless method.ignore_args ~}}
  {{#each_argument method.arguments as |argument| ~}}
  {{#unless @argument_is_value ~}}
  {{#unless argument.ignore_flags ~}}
  /// Options for the `{{class.name}}.{{method.name}}` AMQP method.
  #[derive(Copy, Clone, Debug, Default, PartialEq)]
  pub struct {{camel class.name}}{{camel method.name}}Options {
    {{#each argument.flags as |flag| ~}}
    /// {{lookup @root.protocol.metadata.flags_doc flag.name}}
    pub {{snake flag.name}}: Boolean,
    {{/each ~}}
  }

  {{/unless ~}}
  {{/unless ~}}
  {{/each_argument ~}}
  {{/unless ~}}
  {{/each ~}}
  {{/each ~}}
}

use options::*;

#[derive(Debug)]
#[allow(clippy::enum_variant_names)]
pub(crate) enum Reply {
  ConnectionStep(ConnectionStep),
  {{#each protocol.classes as |class| ~}}
  {{#each class.methods as |method| ~}}
  {{#if method.c2s ~}}
  {{#if method.synchronous ~}}
  {{camel class.name}}{{camel method.name}}Ok(PromiseResolver<{{#if method.metadata.confirmation.type ~}}{{method.metadata.confirmation.type}}{{else}}(){{/if ~}}>{{#if method.metadata.state ~}}{{#each method.metadata.state as |state| ~}}, {{state.type}}{{/each ~}}{{/if ~}}),
  {{/if ~}}
  {{/if ~}}
  {{/each ~}}
  {{/each ~}}
}

impl Channel {
  pub(crate) fn receive_method(&self, method: AMQPClass) -> Result<()> {
    // Close validates the sequence while capturing the received method.
    if !matches!(&method, AMQPClass::Connection(protocol::connection::AMQPMethod::Close(_)) | AMQPClass::Channel(protocol::channel::AMQPMethod::Close(_)))
      && let Err(error) = self.validate_method_sequence() {
        return self.reject_frame_error(0, error, method.get_amqp_class_id(), method.get_amqp_method_id());
    }
    match method {
      {{#each protocol.classes as |class| ~}}
      {{#each class.methods as |method| ~}}
      {{#unless method.metadata.skip ~}}
      {{#if method.s2c ~}}
      AMQPClass::{{camel class.name}}(protocol::{{snake class.name}}::AMQPMethod::{{camel method.name}}(m)) => self.receive_{{snake class.name false}}_{{snake method.name false}}(m),
      {{/if ~}}
      {{/unless ~}}
      {{/each ~}}
      {{/each ~}}
      m => {
        error!("The client should not receive this method");
        self.handle_invalid_contents(format!("unexpected method received on channel {}", self.id), m.get_amqp_class_id(), m.get_amqp_method_id())
      }
    }
  }

  {{#each protocol.classes as |class| ~}}
  {{#each class.methods as |method| ~}}
  {{#unless method.metadata.skip ~}}
  {{#if method.c2s ~}}
{{#unless method.metadata.completion_only ~}}
{{include_more class.name method.name}}{{#unless method.metadata.require_wrapper ~}}{{#if method.is_reply ~}}{{#if method.metadata.internal ~}}pub(crate) {{/if ~}}{{else}}pub {{#if method.metadata.internal ~}}(crate) {{/if ~}}{{/if ~}}async fn {{else}}async fn do_{{/unless ~}}{{snake class.name false}}_{{snake method.name false}}(&self{{#unless method.ignore_args ~}}{{#each_argument method.arguments as |argument| ~}}{{#if @argument_is_value ~}}{{#unless argument.force_default ~}}, {{snake argument.name}}: {{argument.type}}{{/unless ~}}{{else}}{{#unless argument.ignore_flags ~}}, options: {{camel class.name}}{{camel method.name}}Options{{/unless ~}}{{/if ~}}{{/each_argument ~}}{{/unless ~}}{{#if method.metadata.extra_args ~}}{{#each method.metadata.extra_args as |arg| ~}}, {{arg.name}}: {{arg.type}}{{/each ~}}{{/if ~}}) -> Result<{{#if method.metadata.confirmation.type ~}}{{method.metadata.confirmation.type}}{{else}}(){{/if ~}}> {
    self.{{#if method.metadata.require_wrapper ~}}do_{{/if ~}}{{snake class.name false}}_{{snake method.name false}}_completion({{#unless method.ignore_args ~}}{{#each_argument method.arguments as |argument| ~}}{{#if @argument_is_value ~}}{{#unless argument.force_default ~}}{{snake argument.name}}, {{/unless ~}}{{else}}{{#unless argument.ignore_flags ~}}options, {{/unless ~}}{{/if ~}}{{/each_argument ~}}{{/unless ~}}{{#if method.metadata.extra_args ~}}{{#each method.metadata.extra_args as |arg| ~}}{{arg.name}}, {{/each ~}}{{/if ~}})?.await
  }

  {{/unless ~}}
  {{#if method.metadata.completion_only ~}}{{include_more class.name method.name}}{{/if ~}}
  /// Admit this operation and return its native completion receiver.
  /// Install a sink before handing the receiver to a bounded waiter.
  {{#unless method.metadata.require_wrapper ~}}{{#if method.is_reply ~}}{{#if method.metadata.internal ~}}pub(crate) {{/if ~}}{{else}}pub {{#if method.metadata.internal ~}}(crate) {{/if ~}}{{/if ~}}fn {{else}}fn do_{{/unless ~}}{{snake class.name false}}_{{snake method.name false}}_completion(&self{{#unless method.ignore_args ~}}{{#each_argument method.arguments as |argument| ~}}{{#if @argument_is_value ~}}{{#unless argument.force_default ~}}, {{snake argument.name}}: {{argument.type}}{{/unless ~}}{{else}}{{#unless argument.ignore_flags ~}}, options: {{camel class.name}}{{camel method.name}}Options{{/unless ~}}{{/if ~}}{{/each_argument ~}}{{/unless ~}}{{#if method.metadata.extra_args ~}}{{#each method.metadata.extra_args as |arg| ~}}, {{arg.name}}: {{arg.type}}{{/each ~}}{{/if ~}}) -> Result<crate::Completion<{{#if method.metadata.confirmation.type ~}}{{method.metadata.confirmation.type}}{{else}}(){{/if ~}}>> {
    {{#unless class.metadata.channel0_only ~}}
    {{#if method.metadata.channel_init ~}}
    if !self.status.initializing() {
    {{else if method.metadata.channel_deinit ~}}
    if !self.status.closing() {
    {{else if method.metadata.channel_recovery ~}}
    if !self.status.connected_or_recovering() {
    {{else}}
    if !self.status.connected() {
    {{/if ~}}
      return Err(self.status.state_error("{{class.name}}.{{method.name}}"));
    }

    {{/unless ~}}
    {{#if method.metadata.carry_headers ~}}
    self.admit_publish(&exchange, &routing_key, options, &properties)?;
    let _guard = self.publish_lock.lock().unwrap_or_else(|e| e.into_inner());
    {{/if ~}}
    {{#if method.metadata.split_completion ~}}
    let start_hook_res = self.before_basic_publish(options)?;
    {{else if method.metadata.start_hook ~}}
    {{#if method.metadata.start_hook.returns ~}}let start_hook_res = {{/if ~}}self.before_{{snake class.name false}}_{{snake method.name false}}({{#if method.metadata.start_hook.params ~}}{{#each method.metadata.start_hook.params as |param| ~}}{{#unless @first ~}}, {{/unless ~}}{{param}}{{/each ~}}{{/if ~}});
    {{/if ~}}

    {{#if method.metadata.init_clones ~}}
    {{#each method.metadata.init_clones as |init_clone| ~}}
    let {{init_clone.to}} = {{init_clone.from}}.clone();
    {{/each ~}}
    {{/if ~}}
    {{#unless method.ignore_args ~}}
    {{#each_argument method.arguments as |argument| ~}}
    {{#unless @argument_is_value ~}}
    {{#unless argument.ignore_flags ~}}
    let {{camel class.name}}{{camel method.name}}Options {
      {{#each argument.flags as |flag| ~}}
      {{snake flag.name}}{{#if flag.force_default ~}}: _{{/if ~}},
      {{/each ~}}
    } = options;
    {{/unless ~}}
    {{/unless ~}}
    {{/each_argument ~}}
    {{/unless ~}}
    {{#if method.metadata.admission_hook ~}}
    {{method.metadata.admission_hook}}
    {{/if ~}}
    {{#unless method.metadata.carry_headers ~}}
    let (promise, resolver) = Promise::new("{{class.name}}.{{method.name}}");
    {{/unless ~}}
    {{#if method.synchronous ~}}
    let reply = Reply::{{camel class.name}}{{camel method.name}}Ok(resolver.clone(){{#if method.metadata.state ~}}{{#each method.metadata.state as |state| ~}}, {{#if state.provider}}{{state.provider}}{{else}}{{state.name}}{{#if state.clone ~}}.clone(){{/if ~}}{{/if ~}}{{/each ~}}{{/if ~}});
    {{#if method.metadata.nowait_hook ~}}
    let nowait_reply = {{#if method.metadata.nowait_hook.fields ~}}nowait.then(|| {{else}}nowait.then_some({{/if ~}}protocol::{{snake class.name}}::{{camel method.name}}Ok { {{#if method.metadata.nowait_hook.fields ~}}{{#each method.metadata.nowait_hook.fields as |field| ~}}{{field}}: {{field}}.clone(), {{/each ~}}{{/if ~}}{{#if method.metadata.nowait_hook.nonexhaustive_args ~}}..Default::default(){{/if ~}} });
    {{/if ~}}
    {{/if ~}}
    let method = AMQPClass::{{camel class.name}}(protocol::{{snake class.name}}::AMQPMethod::{{camel method.name}} (protocol::{{snake class.name}}::{{camel method.name}} {
      {{#each_argument method.arguments as |argument| ~}}
      {{#if @argument_is_value ~}}
      {{#unless argument.force_default ~}}
      {{snake argument.name}},
      {{/unless ~}}
      {{else}}
      {{#unless argument.ignore_flags ~}}
      {{#each argument.flags as |flag| ~}}
      {{#unless flag.force_default ~}}
      {{snake flag.name}},
      {{/unless ~}}
      {{/each ~}}
      {{/unless ~}}
      {{/if ~}}
      {{/each_argument ~}}
    }));

    {{#unless method.metadata.carry_headers ~}}
    self.admit_frames(&method)?;
    {{/unless ~}}
    {{#if method.metadata.carry_headers ~}}
    self.send_method_frame_with_body("{{class.name}}.{{method.name}}", method, payload, properties, start_hook_res)
    {{else}}
    {{#if method.metadata.resolver_hook ~}}{{method.metadata.resolver_hook}}{{/if ~}}
    {{#if method.metadata.nowait_hook.exact_cancel ~}}
    if let Some(nowait_reply) = nowait_reply {
      self.send_method_frame(method, Box::new(resolver.clone()), None, None);
      let result = self.on_basic_cancel_ok_received(nowait_reply, requested_tag, target);
      resolver.complete(result.clone());
      result?;
    } else {
      self.send_method_frame(method, Box::new(resolver.clone()), Some(ExpectedReply(reply, Box::new(resolver))), None);
    }
    {{else}}
    self.send_method_frame(method, Box::new(resolver.clone()), {{#if method.synchronous ~}}Some(ExpectedReply(reply, Box::new(resolver))), None{{else if method.metadata.connection_step ~}}Some(ExpectedReply(Reply::ConnectionStep(ConnectionStep::{{method.metadata.connection_step}}), Box::new(resolver.clone()))), Some(resolver){{else}}None, Some(resolver){{/if ~}});
    {{#if method.metadata.end_hook ~}}
    self.on_{{snake class.name false}}_{{snake method.name false}}_sent({{#if method.metadata.end_hook.params ~}}{{#each method.metadata.end_hook.params as |param| ~}}{{#unless @first ~}}, {{/unless ~}}{{param}}{{/each ~}}{{/if ~}});
    {{/if ~}}

    {{#if method.synchronous ~}}
    {{#if method.metadata.nowait_hook ~}}
    if let Some(nowait_reply) = nowait_reply {
      self.receive_{{snake class.name false}}_{{snake method.name false}}_ok(nowait_reply)?;
    }
    {{/if ~}}
    {{/if ~}}
    {{/if ~}}
    Ok(promise)
    {{/if ~}}
  }
  {{/if ~}}

  {{#if method.metadata.split_completion ~}}
  /// Admit a publication: install `confirmed` as the sink of its individual
  /// broker confirmation, then send it and return its write receiver.
  /// A write failure cannot drop the confirmation into the legacy aggregate
  /// drain. The sink is installed after the confirmation is registered and
  /// before the frames are queued, so the broker cannot confirm before it
  /// exists: an Ack or Nack reaches it on the I/O thread in wire order, before
  /// a later frame such as a Connection.Close is processed.
  pub fn basic_publish_split_completion(
    &self, exchange: ShortString, routing_key: ShortString,
    options: BasicPublishOptions, payload: &[u8], properties: BasicProperties,
    confirmed: impl FnOnce(Result<Confirmation>) + Send + 'static,
  ) -> Result<crate::Completion<()>> {
    if !self.status.connected() {
      return Err(self.status.state_error("basic.publish"));
    }
    self.admit_publish(&exchange, &routing_key, options, &properties)?;
    let _guard = self.publish_lock.lock().unwrap_or_else(|e| e.into_inner());
    drop(self.before_basic_publish(options)?
      .unwrap_or_else(|| PublisherConfirm::not_requested(self.returned_messages.clone()))
      .into_completion()
      .with_sink(confirmed));
    let BasicPublishOptions { mandatory, immediate } = options;
    let method = AMQPClass::Basic(protocol::basic::AMQPMethod::Publish(protocol::basic::Publish {
      exchange, routing_key, mandatory, immediate,
    }));
    self.send_method_frame_with_body_completion(
      "basic.publish", method, payload, properties,
    )
  }
  {{/if ~}}

  {{#if method.s2c ~}}
  fn receive_{{snake class.name false}}_{{snake method.name false}}(&self, method: protocol::{{snake class.name}}::{{camel method.name}}) -> Result<()> {
  {{#if method.is_reply ~}}
    {{#if class.metadata.channel0_only ~}}
    self.assert_channel0(
      method.get_amqp_class_id(),
      method.get_amqp_method_id(),
    )?;
    {{/if ~}}
    {{#if method.metadata.channel_init ~}}
    if !self.status.initializing() {
    {{else}}
    if !self.status.can_receive_messages() {
    {{/if ~}}
      return Err(self.status.state_error("{{class.name}}.{{method.name}}"));
    }

    match {{#if method.metadata.expected_reply_getter ~}}{{method.metadata.expected_reply_getter}}{{else}}self.frames.find_expected_reply(self.id, |reply| matches!(&reply.0, Reply::{{camel class.name}}{{camel method.name}}(..))){{/if ~}} {
      Some(Reply::{{camel class.name}}{{camel method.name}}(resolver{{#if method.metadata.state ~}}{{#each method.metadata.state as |state| ~}}, {{state.name}}{{/each ~}}{{/if ~}})) => {
        {{#unless method.metadata.confirmation.type ~}}let res ={{/unless ~}}
        {{#if method.arguments ~}}
        self.on_{{snake class.name false}}_{{snake method.name false}}_received(method{{#if method.metadata.confirmation.type ~}}, resolver{{/if ~}}{{#if method.metadata.state ~}}{{#each method.metadata.state as |state| ~}}, {{state.name}}{{/each ~}}{{/if ~}})
        {{else if method.metadata.received_hook ~}}
        self.on_{{snake class.name false}}_{{snake method.name false}}_received({{#if method.metadata.received_hook.params ~}}{{#each method.metadata.received_hook.params as |param| ~}}{{#unless @first ~}}, {{/unless ~}}{{param}}{{/each ~}}{{/if ~}})
        {{else}}
        Ok(())
        {{/if ~}}
        {{#unless method.metadata.confirmation.type ~}};
        resolver.complete(res.clone());
        res
        {{/unless ~}}
      },
      unexpected => {
        self.handle_invalid_contents(format!("unexpected {{class.name}} {{method.name}} received on channel {}, was awaiting for {:?}", self.id, unexpected), method.get_amqp_class_id(), method.get_amqp_method_id())
      },
    }
  {{else if method.metadata.connection_step ~}}
    self.assert_channel0(
      method.get_amqp_class_id(),
      method.get_amqp_method_id(),
    )?;
    if !self.status.can_receive_messages() {
      return Err(self.status.state_error("{{class.name}}.{{method.name}}"));
    }

    match self.frames.find_connection_step(self.id) {
      Some(step) => self.on_{{snake class.name false}}_{{snake method.name false}}_received(method, step),
      None => self.connection_process_error(self.connection_status.state(), None, None),
    }
  {{else}}
    {{#if method.metadata.remote_close ~}}
    {{#if class.metadata.channel0_only ~}}
    let validation = self.validate_channel0().and_then(|()| self.validate_method_sequence());
    let validation = validation.and_then(|()| if self.status.can_receive_messages() { Ok(()) } else { Err(self.status.state_error("{{class.name}}.{{method.name}}")) });
    let existing = self.connection_status.remote_close();
    {{else}}
    let validation = self.validate_method_sequence().and_then(|()| if self.status.can_receive_messages() { Ok(()) } else { Err(self.status.state_error("{{class.name}}.{{method.name}}")) });
    let existing = self.status.remote_close();
    {{/if ~}}
    let close = match existing {
      Some(close) => close,
      None => {
        let received = RemoteClose::{{method.metadata.remote_close}}(method.clone());
        {{#if class.metadata.channel0_only}}
        let context = self.connection_close_observer.as_ref().and_then(|observer| observer.received(&received, validation.is_ok()));
        {{else}}
        let dispatch = if validation.is_ok() && AMQPError::try_from(method.clone()).is_ok() {
          self.frames.matching_dispatch(self.id, method.class_id, method.method_id)
        } else {
          None
        };
        // Channel zero has no application channel to capture a rejected Close.
        let observer = if self.id == 0 && validation.as_ref().is_err_and(|error| matches!(error.kind(), ErrorKind::ProtocolViolation(_))) {
          &self.connection_close_observer
        } else {
          &self.remote_close_observer
        };
        let context = observer.as_ref().and_then(|observer| {
          observer.received_with_dispatch(&received, validation.is_ok(), dispatch.as_ref())
        });
        {{/if}}
        Arc::new(ReceivedClose::new(received, context))
      }
    };
    let close = self.{{#if class.metadata.channel0_only ~}}connection_status{{else}}status{{/if ~}}.set_remote_close(close);
    if let Err(error) = validation {
      let error = error.with_remote_close(Some(close));
      if matches!(error.kind(), ErrorKind::ProtocolViolation(_)) {
        self.reject_connection_frame(&error, method.get_amqp_class_id(), method.get_amqp_method_id());
      }
      return Err(error);
    }
    self.on_{{snake class.name false}}_{{snake method.name false}}_received(method, close)
    {{else}}
    {{#if class.metadata.channel0_only ~}}
    self.assert_channel0(method.get_amqp_class_id(), method.get_amqp_method_id())?;
    {{/if ~}}
    if !self.status.can_receive_messages() {
      return Err(self.status.state_error("{{class.name}}.{{method.name}}"));
    }
    self.on_{{snake class.name false}}_{{snake method.name false}}_received(method)
    {{/if ~}}
  {{/if ~}}
  }
  {{/if ~}}
  {{/unless ~}}
  {{/each ~}}
  {{/each ~}}
}
