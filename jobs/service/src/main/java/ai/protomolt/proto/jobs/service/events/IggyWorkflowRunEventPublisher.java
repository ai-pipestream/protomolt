package ai.protomolt.proto.jobs.service.events;

import ai.protomolt.proto.iggy.IggyEndpointConfig;
import ai.protomolt.proto.iggy.IggyEventPublisher;
import ai.protomolt.proto.iggy.IggyTopicSpec;
import ai.protomolt.proto.jobs.v1.WorkflowRunEvent;
import java.util.Objects;

/**
 * Native Apache Iggy binary TCP implementation of
 * {@link WorkflowRunEventRelay.CloseablePublisher}. Sends bare binary
 * {@link WorkflowRunEvent} protobuf payloads with the typed {@code protomolt.schema.v1}
 * user header keyed by {@code job_id}.
 */
public final class IggyWorkflowRunEventPublisher
        implements WorkflowRunEventRelay.CloseablePublisher {

    private final IggyEventPublisher<WorkflowRunEvent> publisher;

    /**
     * Opens a native Apache Iggy publisher for {@link WorkflowRunEvent} records,
     * auto-creating the stream and single-partition topic when absent.
     *
     * @param endpoint the Apache Iggy TCP endpoint and credentials
     * @param topic the workflow-run-events topic name
     */
    public IggyWorkflowRunEventPublisher(IggyEndpointConfig endpoint, String topic) {
        this(endpoint, IggyTopicSpec.autoCreated(topic));
    }

    /**
     * Opens a native Apache Iggy publisher with explicit topic provisioning rules.
     *
     * @param endpoint the Apache Iggy TCP endpoint and credentials
     * @param topicSpec target topic and auto-provisioning options
     */
    public IggyWorkflowRunEventPublisher(IggyEndpointConfig endpoint, IggyTopicSpec topicSpec) {
        this.publisher = new IggyEventPublisher<>(
                Objects.requireNonNull(endpoint, "endpoint"),
                Objects.requireNonNull(topicSpec, "topicSpec"),
                WorkflowRunEvent.getDescriptor());
    }

    @Override
    public void publish(String key, WorkflowRunEvent event) {
        publisher.publish(key, event);
    }

    @Override
    public void close() {
        publisher.close();
    }
}
