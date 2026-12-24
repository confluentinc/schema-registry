/*
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.confluent.kafka.serializers.protobuf;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

import com.google.protobuf.Descriptors.FileDescriptor;
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchema;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ref.WeakReference;
import org.junit.Test;

public class ProtobufSchemaClassLoaderTest {

  private static final String CUSTOM_OPTIONS =
      "io.confluent.kafka.serializers.protobuf.test.CustomOptions";

  // CustomOptions has an enum option whose enum is in the same file, so its converted file
  // refers back to its own descriptor. Caching it must not keep the class's loader alive.
  @Test(timeout = 60000)
  public void testSchemaFromDescriptorDoesNotPinClassLoader() throws Exception {
    WeakReference<ClassLoader> loader = buildSchemaInOwnLoader();
    for (int i = 0; i < 100 && loader.get() != null; i++) {
      System.gc();
    }
    assertNull("the class loader of a descriptor was kept alive", loader.get());
  }

  private static WeakReference<ClassLoader> buildSchemaInOwnLoader() throws Exception {
    ClassLoader loader = new OwnLoader();
    Class<?> cls = Class.forName(CUSTOM_OPTIONS, true, loader);
    assertSame(loader, cls.getClassLoader());
    FileDescriptor file = (FileDescriptor) cls.getMethod("getDescriptor").invoke(null);
    assertNotNull(new ProtobufSchema(file).canonicalString());
    return new WeakReference<>(loader);
  }

  // Defines the CustomOptions classes itself; everything else comes from the test's loader.
  private static class OwnLoader extends ClassLoader {

    OwnLoader() {
      super(ProtobufSchemaClassLoaderTest.class.getClassLoader());
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      if (!name.equals(CUSTOM_OPTIONS) && !name.startsWith(CUSTOM_OPTIONS + "$")) {
        return super.loadClass(name, resolve);
      }
      synchronized (getClassLoadingLock(name)) {
        Class<?> cls = findLoadedClass(name);
        if (cls == null) {
          String resource = name.replace('.', '/') + ".class";
          try (InputStream in = getParent().getResourceAsStream(resource)) {
            if (in == null) {
              throw new ClassNotFoundException(name);
            }
            byte[] bytes = in.readAllBytes();
            cls = defineClass(name, bytes, 0, bytes.length);
          } catch (IOException e) {
            throw new ClassNotFoundException(name, e);
          }
        }
        if (resolve) {
          resolveClass(cls);
        }
        return cls;
      }
    }
  }
}
