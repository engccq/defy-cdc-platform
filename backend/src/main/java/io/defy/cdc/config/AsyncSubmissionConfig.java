package io.defy.cdc.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import org.springframework.core.task.AsyncTaskExecutor;

@Configuration
@EnableAsync
public class AsyncSubmissionConfig {
    @Bean(name = "cdcSubmissionExecutor")
    public AsyncTaskExecutor cdcSubmissionExecutor(org.springframework.core.env.Environment env) {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        int size = Integer.parseInt(env.getProperty("cdc.submission.pool-size", "4"));
        if (size < 1 || size > 32) throw new IllegalArgumentException("CDC_SUBMISSION_POOL_SIZE must be between 1 and 32");
        executor.setCorePoolSize(size);
        executor.setMaxPoolSize(size);
        executor.setQueueCapacity(size * 8);
        executor.setThreadNamePrefix("cdc-submit-");
        executor.setWaitForTasksToCompleteOnShutdown(false);
        executor.initialize();
        return executor;
    }
}
