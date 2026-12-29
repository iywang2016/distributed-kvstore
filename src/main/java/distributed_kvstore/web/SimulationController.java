package distributed_kvstore.web;

import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequestMapping("/api/simulations")
public class SimulationController {
  private final SimulationService simulationService;

  public SimulationController(SimulationService simulationService) {
    this.simulationService = simulationService;
  }

  @PostMapping
  public ResponseEntity<SimulationResult> start(@RequestBody SimulationRequest request) {
    try {
      return ResponseEntity.accepted().body(simulationService.start(request));
    } catch (IllegalArgumentException exception) {
      return ResponseEntity.badRequest()
          .body(
              new SimulationResult(
                  null,
                  "INVALID",
                  request.partitionOption(),
                  0,
                  0,
                  Map.of(),
                  exception.getMessage()));
    }
  }

  @GetMapping("/{id}")
  public ResponseEntity<SimulationResult> get(@PathVariable String id) {
    SimulationResult result = simulationService.get(id);
    return result == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(result);
  }

  @GetMapping(value = "/{id}/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
  public ResponseEntity<SseEmitter> events(@PathVariable String id) {
    try {
      return ResponseEntity.ok(simulationService.subscribeToNetworkEvents(id));
    } catch (IllegalArgumentException exception) {
      return ResponseEntity.notFound().build();
    }
  }
}