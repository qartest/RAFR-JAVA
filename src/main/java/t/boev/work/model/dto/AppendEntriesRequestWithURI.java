package t.boev.work.model.dto;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;

import java.net.URI;

@Getter
@Setter
@AllArgsConstructor
public class AppendEntriesRequestWithURI {
    AppendEntriesRequest request;
    URI uri;
}
