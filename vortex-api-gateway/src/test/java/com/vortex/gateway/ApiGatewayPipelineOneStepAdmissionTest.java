package com.vortex.gateway;

/**
 * Every test of {@link ApiGatewayPipelineTest} again, with the admission made in one step (the in-memory twin of
 * {@code admit_order.lua}, ADR 0020): the pipeline's answers, its order ids, what it publishes and what it holds must
 * not depend on whether the rate limit, claim, order id and reserve are separate calls or one.
 */
class ApiGatewayPipelineOneStepAdmissionTest extends ApiGatewayPipelineTest {
    @Override
    boolean oneStepAdmission() {
        return true;
    }
}
