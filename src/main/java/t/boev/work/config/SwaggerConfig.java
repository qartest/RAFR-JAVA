package t.boev.work.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class SwaggerConfig {

    @Bean
    public OpenAPI raftOpenAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("Raft API")
                        .description(
                                "Raft consensus algorithm implementation"
                        )
                        .version("1.0"));
    }
}