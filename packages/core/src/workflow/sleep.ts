import type { StringValue } from 'ms';
import ms from 'ms';
import { EventConsumerResult } from '../events-consumer.js';
import { WorkflowSuspension } from '../global.js';
import type { WorkflowOrchestratorContext } from '../private.js';
import { withResolvers } from '../util.js';

export function createSleep(ctx: WorkflowOrchestratorContext) {
  return async function sleepImpl(param: StringValue | Date): Promise<void> {
    const { promise, resolve } = withResolvers<void>();
    const correlationId = `timer_${ctx.generateUlid()}`;

    // Calculate the resume time
    let resumeAt: Date;
    if (typeof param === 'string') {
      const durationMs = ms(param);
      if (typeof durationMs !== 'number' || durationMs < 0) {
        throw new Error(
          `Invalid sleep duration: "${param}". Expected a valid duration string like "1s", "1m", "1h", etc.`
        );
      }
      resumeAt = new Date(Date.now() + durationMs);
    } else if (param instanceof Date) {
      if (param.getTime() <= Date.now()) {
        throw new Error(
          `Invalid sleep date: "${param}". Expected a future date.`
        );
      }
      resumeAt = param;
    } else {
      throw new Error(
        `Invalid sleep parameter. Expected a duration string or Date object.`
      );
    }

    // Add timer to invocations queue
    ctx.invocationsQueue.push({
      type: 'timer',
      correlationId,
      resumeAt,
    });

    ctx.eventsConsumer.subscribe((event) => {
      // If there are no events and we're sleeping for timer_completed,
      // suspend the workflow until the timer fires
      if (!event) {
        setTimeout(() => {
          ctx.onWorkflowError(
            new WorkflowSuspension(ctx.invocationsQueue, ctx.globalThis)
          );
        }, 0);
        return EventConsumerResult.Finished;
      }

      // Check for timer_created event to remove this timer from the queue
      if (
        event?.eventType === 'timer_created' &&
        event.correlationId === correlationId
      ) {
        // Remove this timer from the invocations queue if it exists
        const index = ctx.invocationsQueue.findIndex(
          (item) =>
            item.type === 'timer' && item.correlationId === correlationId
        );
        if (index !== -1) {
          ctx.invocationsQueue.splice(index, 1);
        }
        return EventConsumerResult.Consumed;
      }

      // Check for timer_completed event and verify the time has elapsed
      if (
        event?.eventType === 'timer_completed' &&
        event.correlationId === correlationId
      ) {
        // Check if the timer has actually elapsed based on the event timestamp
        const eventTime = event.createdAt.getTime();
        if (eventTime >= resumeAt.getTime()) {
          // Timer has elapsed, resolve the sleep
          setTimeout(() => {
            resolve();
          }, 0);
          return EventConsumerResult.Finished;
        }
        // Timer hasn't elapsed yet, keep sleeping
        return EventConsumerResult.Consumed;
      }

      return EventConsumerResult.NotConsumed;
    });

    return promise;
  };
}
