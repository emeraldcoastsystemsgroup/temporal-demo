/*
 * Lists what the demo's Java offers Temporal: its workflows with their signals, queries and updates, its steps, and
 * the fields of the values that travel. `python -m tools.languages` compares the list with Python's.
 *
 *     ./bin/java blocks.Contract
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.temporal.activity.ActivityInterface;
import io.temporal.common.metadata.POJOActivityInterfaceMetadata;
import io.temporal.common.metadata.POJOActivityMethodMetadata;
import io.temporal.common.metadata.POJOWorkflowInterfaceMetadata;
import io.temporal.common.metadata.POJOWorkflowMethodMetadata;
import io.temporal.common.metadata.WorkflowMethodType;
import io.temporal.workflow.WorkflowInterface;
import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Stream;

/** The program that prints the list, as JSON. */
public final class Contract {
  private static final PropertyNamingStrategies.NamingBase AS_PYTHON =
      (PropertyNamingStrategies.NamingBase) PropertyNamingStrategies.SNAKE_CASE;

  private Contract() {}

  /**
   * Print, for every folder of the demo's Java, its workflows, its steps and its values.
   *
   * @param line Not used.
   * @throws Exception The demo's own classes cannot be read.
   */
  public static void main(String[] line) throws Exception {
    Map<String, Map<String, Object>> features = new TreeMap<>();
    for (Class<?> kind : classes()) {
      String name = kind.getName();
      String feature = name.substring(0, name.indexOf('.'));
      Map<String, Object> found = features.computeIfAbsent(feature, unused -> empty());
      if (kind.isInterface() && kind.isAnnotationPresent(WorkflowInterface.class)) {
        workflow(kind, part(found, "workflows"));
      } else if (kind.isInterface() && kind.isAnnotationPresent(ActivityInterface.class)) {
        for (POJOActivityMethodMetadata step : POJOActivityInterfaceMetadata.newInstance(kind).getMethodsMetadata()) {
          part(found, "steps").put(step.getActivityTypeName(), step.getMethod().getParameterCount());
        }
      } else if (!kind.isInterface() && !fields(kind).isEmpty()) {
        part(found, "values").put(kind.getSimpleName(), fields(kind));
      }
    }
    ObjectMapper json = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    System.out.println(json.writeValueAsString(features));
  }

  private static Map<String, Object> empty() {
    Map<String, Object> found = new TreeMap<>();
    found.put("workflows", new TreeMap<String, Object>());
    found.put("steps", new TreeMap<String, Object>());
    found.put("values", new TreeMap<String, Object>());
    return found;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> part(Map<String, Object> found, String name) {
    return (Map<String, Object>) found.get(name);
  }

  /** Note a workflow's name, how many values it is started with, and the names a client can send it and ask it. */
  private static void workflow(Class<?> kind, Map<String, Object> workflows) {
    POJOWorkflowInterfaceMetadata described = POJOWorkflowInterfaceMetadata.newInstance(kind);
    if (!described.getWorkflowType().isPresent()) {
      return;
    }
    Map<String, Object> said = new TreeMap<>();
    for (WorkflowMethodType sort : WorkflowMethodType.values()) {
      List<String> names = new ArrayList<>();
      for (POJOWorkflowMethodMetadata method : described.getMethodsMetadata()) {
        if (method.getType() == sort) {
          names.add(method.getName());
        }
      }
      java.util.Collections.sort(names);
      if (sort == WorkflowMethodType.SIGNAL) {
        said.put("signals", names);
      } else if (sort == WorkflowMethodType.QUERY) {
        said.put("queries", names);
      } else if (sort == WorkflowMethodType.UPDATE) {
        said.put("updates", names);
      }
    }
    said.put("arguments", described.getWorkflowMethod().get().getWorkflowMethod().getParameterCount());
    workflows.put(described.getWorkflowType().get(), said);
  }

  /** List a class's public fields that travel, under the names they have in JSON. */
  private static List<String> fields(Class<?> kind) {
    List<String> names = new ArrayList<>();
    for (Field field : kind.getFields()) {
      // A field that takes every name the class does not know has no name of its own in JSON.
      boolean travels = !field.isAnnotationPresent(JsonAnySetter.class) && !field.isAnnotationPresent(JsonIgnore.class);
      if (!Modifier.isStatic(field.getModifiers()) && travels) {
        JsonProperty named = field.getAnnotation(JsonProperty.class);
        names.add(named == null || named.value().isEmpty() ? AS_PYTHON.translate(field.getName()) : named.value());
      }
    }
    java.util.Collections.sort(names);
    return names;
  }

  /**
   * Find the demo's own classes: those in the file, or in the folder, this class came from.
   *
   * @return The classes, not yet started.
   * @throws Exception The place cannot be read.
   */
  private static List<Class<?>> classes() throws Exception {
    File from = new File(Contract.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    List<String> names = new ArrayList<>();
    if (from.isDirectory()) {
      Path top = from.toPath();
      try (Stream<Path> files = Files.walk(top)) {
        files.forEach(file -> names.add(top.relativize(file).toString().replace(File.separatorChar, '/')));
      }
    } else {
      try (JarFile jar = new JarFile(from)) {
        for (Enumeration<JarEntry> entries = jar.entries(); entries.hasMoreElements(); ) {
          names.add(entries.nextElement().getName());
        }
      }
    }
    List<Class<?>> found = new ArrayList<>();
    for (String name : names) {
      if (name.endsWith(".class") && name.contains("/")) {
        String kind = name.substring(0, name.length() - 6).replace('/', '.');
        found.add(Class.forName(kind, false, Contract.class.getClassLoader()));
      }
    }
    return found;
  }
}
