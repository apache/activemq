/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.activemq.util.URISupport.CompositeData;
import org.junit.Test;

public class URISupportTest {

    @Test
    public void testEmptyCompositePath() throws Exception {
        CompositeData data = URISupport.parseComposite(new URI("broker:()/localhost?persistent=false"));
        assertEquals(0, data.getComponents().length);
    }

    @Test
    public void testCompositePath() throws Exception {
        CompositeData data = URISupport.parseComposite(new URI("test:(path)/path"));
        assertEquals("path", data.getPath());
        data = URISupport.parseComposite(new URI("test:path"));
        assertNull(data.getPath());
    }

    @Test
    public void testSimpleComposite() throws Exception {
        CompositeData data = URISupport.parseComposite(new URI("test:part1"));
        assertEquals(1, data.getComponents().length);
    }

    @Test
    public void testComposite() throws Exception {
        URI uri = new URI("test:(part1://host,part2://(sub1://part,sube2:part))");
        CompositeData data = URISupport.parseComposite(uri);
        assertEquals(2, data.getComponents().length);
    }

    @Test
    public void testEmptyCompositeWithParenthesisInParam() throws Exception {
        URI uri = new URI("failover://()?updateURIsURL=file:/C:/Dir(1)/a.csv");
        CompositeData data = URISupport.parseComposite(uri);
        assertEquals(0, data.getComponents().length);
        assertEquals(1, data.getParameters().size());
        assertTrue(data.getParameters().containsKey("updateURIsURL"));
        assertEquals("file:/C:/Dir(1)/a.csv", data.getParameters().get("updateURIsURL"));
    }

    @Test
    public void testCompositeWithParenthesisInParam() throws Exception {
        URI uri = new URI("failover://(test)?updateURIsURL=file:/C:/Dir(1)/a.csv");
        CompositeData data = URISupport.parseComposite(uri);
        assertEquals(1, data.getComponents().length);
        assertEquals(1, data.getParameters().size());
        assertTrue(data.getParameters().containsKey("updateURIsURL"));
        assertEquals("file:/C:/Dir(1)/a.csv", data.getParameters().get("updateURIsURL"));
    }

    @Test
    public void testCompositeWithComponentParam() throws Exception {
        CompositeData data = URISupport.parseComposite(new URI("test:(part1://host?part1=true)?outside=true"));
        assertEquals(1, data.getComponents().length);
        assertEquals(1, data.getParameters().size());
        Map<String, String> part1Params = URISupport.parseParameters(data.getComponents()[0]);
        assertEquals(1, part1Params.size());
        assertTrue(part1Params.containsKey("part1"));
    }

    @Test
    public void testParsingURI() throws Exception {
        URI source = new URI("tcp://localhost:61626/foo/bar?cheese=Edam&x=123");

        Map<String, String> map = URISupport.parseParameters(source);

        assertEquals("Size: " + map, 2, map.size());
        assertMapKey(map, "cheese", "Edam");
        assertMapKey(map, "x", "123");

        URI result = URISupport.removeQuery(source);

        assertEquals("result", new URI("tcp://localhost:61626/foo/bar"), result);
    }

    protected void assertMapKey(Map<String, String> map, String key, Object expected) {
        assertEquals("Map key: " + key, map.get(key), expected);
    }

    @Test
    public void testParsingCompositeURI() throws URISyntaxException {
        CompositeData data = URISupport.parseComposite(new URI("broker://(tcp://localhost:61616)?name=foo"));
        assertEquals("one component", 1, data.getComponents().length);
        assertEquals("Size: " + data.getParameters(), 1, data.getParameters().size());
    }

    @Test
    public void testCheckParenthesis() throws Exception {
        String str = "fred:(((ddd))";
        assertFalse(URISupport.checkParenthesis(str));
        str += ")";
        assertTrue(URISupport.checkParenthesis(str));
    }

    @Test
    public void testCreateWithQuery() throws Exception {
        URI source = new URI("vm://localhost");
        URI dest = URISupport.createURIWithQuery(source, "network=true&one=two");

        assertEquals("correct param count", 2, URISupport.parseParameters(dest).size());
        assertEquals("same uri, host", source.getHost(), dest.getHost());
        assertEquals("same uri, scheme", source.getScheme(), dest.getScheme());
        assertFalse("same uri, ssp", dest.getQuery().equals(source.getQuery()));
    }

    @Test
    public void testParsingParams() throws Exception {
        URI uri = new URI("static:(http://localhost:61617?proxyHost=jo&proxyPort=90)?proxyHost=localhost&proxyPort=80");
        Map<String,String>parameters = URISupport.parseParameters(uri);
        verifyParams(parameters);
        uri = new URI("static://http://localhost:61617?proxyHost=localhost&proxyPort=80");
        parameters = URISupport.parseParameters(uri);
        verifyParams(parameters);
        uri = new URI("http://0.0.0.0:61616");
        parameters = URISupport.parseParameters(uri);
    }

    @Test
    public void testCompositeCreateURIWithQuery() throws Exception {
        String queryString = "query=value";
        URI originalURI = new URI("outerscheme:(innerscheme:innerssp)");
        URI querylessURI = originalURI;
        assertEquals(querylessURI, URISupport.createURIWithQuery(originalURI, null));
        assertEquals(querylessURI, URISupport.createURIWithQuery(originalURI, ""));
        assertEquals(new URI(querylessURI + "?" + queryString), URISupport.createURIWithQuery(originalURI, queryString));
        originalURI = new URI("outerscheme:(innerscheme:innerssp)?outerquery=0");
        assertEquals(querylessURI, URISupport.createURIWithQuery(originalURI, null));
        assertEquals(querylessURI, URISupport.createURIWithQuery(originalURI, ""));
        assertEquals(new URI(querylessURI + "?" + queryString), URISupport.createURIWithQuery(originalURI, queryString));
        originalURI = new URI("outerscheme:(innerscheme:innerssp?innerquery=0)");
        querylessURI = originalURI;
        assertEquals(querylessURI, URISupport.createURIWithQuery(originalURI, null));
        assertEquals(querylessURI, URISupport.createURIWithQuery(originalURI, ""));
        assertEquals(new URI(querylessURI + "?" + queryString), URISupport.createURIWithQuery(originalURI, queryString));
        originalURI = new URI("outerscheme:(innerscheme:innerssp?innerquery=0)?outerquery=0");
        assertEquals(querylessURI, URISupport.createURIWithQuery(originalURI, null));
        assertEquals(querylessURI, URISupport.createURIWithQuery(originalURI, ""));
        assertEquals(new URI(querylessURI + "?" + queryString), URISupport.createURIWithQuery(originalURI, queryString));
    }

    @Test
    public void testApplyParameters() throws Exception {

        URI uri = new URI("http://0.0.0.0:61616");
        Map<String,String> parameters = new HashMap<String, String>();
        parameters.put("t.proxyHost", "localhost");
        parameters.put("t.proxyPort", "80");

        uri = URISupport.applyParameters(uri, parameters);
        Map<String,String> appliedParameters = URISupport.parseParameters(uri);
        assertEquals("all params applied  with no prefix", 2, appliedParameters.size());

        // strip off params again
        uri = URISupport.createURIWithQuery(uri, null);

        uri = URISupport.applyParameters(uri, parameters, "joe");
        appliedParameters = URISupport.parseParameters(uri);
        assertTrue("no params applied as none match joe", appliedParameters.isEmpty());

        uri = URISupport.applyParameters(uri, parameters, "t.");
        verifyParams(URISupport.parseParameters(uri));
    }

    /** java.net.URI finds no query behind the brackets, so the options there were replaced */
    @Test
    public void testApplyParametersKeepsTheOptionsOfACompositeURI() throws Exception {
        Map<String,String> parameters = Map.of("discovered.timeout", "3000", "other", "1");
        for (String location : new String[] {"failover:(tcp://a:1?x=1,tcp://b:2)", "failover://(tcp://a:1?x=1,tcp://b:2)"}) {
            URI uri = URISupport.applyParameters(new URI(location + "?randomize=false&nested.y=2"), parameters, "discovered.");
            assertEquals(location, Map.of("randomize", "false", "nested.y", "2", "timeout", "3000"), URISupport.parseParameters(uri));
            assertEquals(location, 2, URISupport.parseComposite(uri).getComponents().length);
            assertEquals(location, Map.of("x", "1"), URISupport.parseParameters(URISupport.parseComposite(uri).getComponents()[0]));

            uri = URISupport.applyParameters(new URI(location), parameters, "discovered.");
            assertEquals(location, Map.of("timeout", "3000"), URISupport.parseParameters(uri));
        }
    }

    /**
     * Failover and discovery add options to an address. All that it has itself must be read as before, in every place of
     * a composite one, whatever characters are escaped in it.
     */
    @Test
    public void testAddedOptionsDoNotChangeTheOthers() throws Exception {
        Map<String, String> added = Map.of("plain", "1", "list", "a,b", "odd", "a&b=c%2C+d?e;f (g)#h\u00e9");
        for (String value : new String[] {"a%2Cb", "a%252Cb", "a%20b", "a+b", "a%2Bb", "a%2525b", "a%2526b", "a%3Db", "a%3Bb", "a%253Fb", "%C3%A9", "a%23b", "a%28b%29"}) {
            for (String location : new String[] {"tcp://h:1", "tcp://h:1?x=$", "tcp://h:1?x=$&y=2#end", "failover:(tcp://h:1?x=$,tcp://g:2)",
                    "failover:(tcp://h:1?x=$)?nested.x=$", "failover://(tcp://h:1)?nested.x=$&y=2#end", "static:(failover:(tcp://h:1?x=$)?nested.x=$)?y=2",
                    "failover:tcp://h:1", "failover:tcp://h:1?x=$", "static:failover:(tcp://h:1?x=$)?nested.x=$"}) {
                URI uri = new URI(location.replace("$", value));
                String before = readAll(uri, Map.of());
                URI merged = URISupport.addOptions(uri, added);
                assertEquals(uri + " -> " + merged, before, readAll(merged, added));
                assertEquals("twice", merged, URISupport.addOptions(merged, added));
                assertEquals(uri, URISupport.addOptions(uri, Map.of()));

                merged = URISupport.applyParameters(uri, Map.of("discovered.list", "a,b", "discovered.odd", added.get("odd"), "other", "1"), "discovered.");
                assertEquals(uri + " -> " + merged, before, readAll(merged, Map.of("list", "a,b", "odd", added.get("odd"))));
            }
        }
    }

    /** Without brackets all options are for the addresses, so each one gets what is added. */
    @Test
    public void testAddedOptionsReachEveryAddress() throws Exception {
        Map<String, String> added = Map.of("x", "a,b;c&d=(e)?f%2C+ g", "y", "2");
        String text = addedText(added);
        for (String[] expected : new String[][] {{"failover:tcp://g:1,tcp://h:1", "failover:tcp://g:1?$,tcp://h:1?$"}, {"failover://tcp://g:1,tcp://h:1#end", "failover://tcp://g:1?$,tcp://h:1?$#end"},
                {"failover:tcp://g:1?z=a%2Cb,tcp://h:1", "failover:tcp://g:1?z=a%2Cb&$,tcp://h:1?$"}, {"failover:tcp://g:1,tcp://h:1?z=3", "failover:tcp://g:1?$,tcp://h:1?z=3&$"},
                {"failover:failover:tcp://g:1,tcp://h:1", "failover:failover:tcp://g:1?$,tcp://h:1?$"}, {"static:failover://tcp://g:1,tcp://h:1", "static:failover://tcp://g:1?$,tcp://h:1?$"}}) {
            URI uri = URISupport.addOptions(new URI(expected[0]), added);
            assertEquals(expected[1].replace("$", text), uri.toString());
            assertSame("twice", uri, URISupport.addOptions(uri, added));
        }
        // brackets have options of their own
        URI uri = URISupport.addOptions(new URI("static:failover:(tcp://f:1,tcp://g:1),tcp://h:1"), Map.of("y", "2"));
        assertEquals("static:failover:(tcp://f:1,tcp://g:1)?y=2,tcp://h:1?y=2", uri.toString());
        // only where it is missing
        uri = URISupport.addOptions(new URI("failover:tcp://g:1?y=2,tcp://h:1?y=3"), Map.of("y", "2"));
        assertEquals("failover:tcp://g:1?y=2,tcp://h:1?y=3&y=2", uri.toString());
    }

    /** as it is in a single address */
    private static String addedText(Map<String, String> added) throws Exception {
        URI uri = URISupport.addOptions(new URI("tcp://h:1"), added);
        assertEquals(added, URISupport.parseParameters(uri));
        return uri.getRawQuery();
    }

    /** No character of a value may look like the end of it, neither as it is written nor decoded once. */
    @Test
    public void testAddedValuesHaveNoSeparators() throws Exception {
        for (String separator : "&;?=,+%#/()[] ".split("")) {
            String query = addedText(Map.of("x", "a" + separator + "y=1"));
            assertTrue(query, query.matches("x=a[%+][0-9A-Fy][^&;?,+#/()]*"));
            assertEquals(query, 1, URI.create("tcp://h:1?" + query).getQuery().split("[&;?]").length);
        }
    }

    /** The options of the URI and of every address in it. Those that were added have to be there once, and are left out. */
    private static String readAll(URI uri, Map<String, String> added) throws Exception {
        List<Map<String, String>> options = new ArrayList<>();
        StringBuilder text = new StringBuilder();
        read(uri, options, text);
        if (!added.isEmpty()) {
            var with = options.stream().filter(map -> map.entrySet().containsAll(added.entrySet())).toList();
            assertEquals("added options in " + uri, 1, with.size());
            with.get(0).keySet().removeAll(added.keySet());
        }
        return text + " " + options + " " + uri.getFragment();
    }

    private static void read(URI uri, List<Map<String, String>> options, StringBuilder text) throws Exception {
        text.append(uri.getScheme()).append(uri.getHost()).append(uri.getPort()).append('(');
        if (uri.isOpaque() || URISupport.isCompositeURI(uri)) {
            CompositeData data = URISupport.parseComposite(uri);
            options.add(new TreeMap<>(data.getParameters()));
            for (URI component : data.getComponents()) {
                read(component, options, text);
            }
        } else {
            options.add(new TreeMap<>(URISupport.parseParameters(uri)));
        }
        text.append(')');
    }

    /** Only the options of the URI itself are replaced, and the rest of its text stays as it is. */
    @Test
    public void testCreateURIWithQueryKeepsTheRest() throws Exception {
        for (String[] expected : new String[][] {{"tcp://h:1/a%20b?x=1#e%20f", "tcp://h:1/a%20b?y=2#e%20f"}, {"tcp://h:1?x=(1)&z=3", "tcp://h:1?y=2"}, {"tcp://h:1", "tcp://h:1?y=2"},
                {"failover:(tcp://h:1?x=a%2Cb%25c)?z=3", "failover:(tcp://h:1?x=a%2Cb%25c)?y=2"}, {"failover://(tcp://h:1?x=a%2Cb)?z=(3)", "failover://(tcp://h:1?x=a%2Cb)?y=2"},
                {"failover:(tcp://h:1?x=a%2Cb)", "failover:(tcp://h:1?x=a%2Cb)?y=2"}}) {
            assertEquals(expected[1], URISupport.createURIWithQuery(new URI(expected[0]), "y=2").toString());
            assertEquals(expected[1].replace("?y=2", ""), URISupport.removeQuery(new URI(expected[0])).toString());
        }
        Map<String, String> options = Map.of("odd", "a&b=c%2C+d?e;f (g)#h\u00e9", "list", "a,b");
        for (String location : new String[] {"tcp://h:1?x=1", "failover:(tcp://h:1)?x=1", "failover://(tcp://h:1?x=1)"}) {
            assertEquals(location, options, URISupport.parseParameters(URISupport.createRemainingURI(new URI(location), options)));
        }
    }

    @Test
    public void testOptionsAreNotAddedTwice() throws Exception {
        for (String location : new String[] {"tcp://h:1?x=a%2Cb", "failover:(tcp://h:1)?x=a%2Cb", "failover:tcp://h:1?x=a%2Cb"}) {
            URI uri = new URI(location);
            assertSame(uri, URISupport.addOptions(uri, Map.of("x", "a,b")));
            assertEquals(location + "&y=1", URISupport.addOptions(uri, Map.of("x", "a,b", "y", "1")).toString());
        }
        assertEquals("tcp://h:1?x=1", URISupport.addOptions(new URI("tcp://h:1?"), Map.of("x", "1")).toString());
        assertEquals("tcp://h:1?x", URISupport.addOptions(new URI("tcp://h:1"), Collections.singletonMap("x", null)).toString());
    }

    @Test
    public void testGetOptions() throws Exception {
        assertEquals("a=b&c=d", URISupport.getOptions(new URI("tcp://host:1?a=b&c=d")));
        assertEquals("as it is written", "a=b%2Cc", URISupport.getOptions(new URI("tcp://host:1?a=b%2Cc")));
        assertEquals("as it is written", "a=b%2Cc", URISupport.getOptions(new URI("failover:(tcp://host:1?x=1)?a=b%2Cc")));
        assertNull(URISupport.getOptions(new URI("tcp://host:1")));
        assertEquals("a=b", URISupport.getOptions(new URI("failover:(tcp://host:1?x=1)?a=b")));
        assertEquals("a=b", URISupport.getOptions(new URI("failover://(tcp://host:1?x=1)?a=b")));
        assertNull(URISupport.getOptions(new URI("failover:(tcp://host:1?x=1)")));
        assertNull(URISupport.getOptions(new URI("failover://(tcp://host:1?x=1)")));
    }

    private void verifyParams(Map<String,String> parameters) {
        assertEquals(parameters.get("proxyHost"), "localhost");
        assertEquals(parameters.get("proxyPort"), "80");
    }

    @Test
    public void testIsCompositeURIWithQueryNoSlashes() throws URISyntaxException {
        URI[] compositeURIs = new URI[] { new URI("test:(part1://host?part1=true)?outside=true"), new URI("broker:(tcp://localhost:61616)?name=foo") };
        for (URI uri : compositeURIs) {
            assertTrue(uri + " must be detected as composite URI", URISupport.isCompositeURI(uri));
        }
    }

    @Test
    public void testIsCompositeURIWithQueryAndSlashes() throws URISyntaxException {
        URI[] compositeURIs = new URI[] { new URI("test://(part1://host?part1=true)?outside=true"), new URI("broker://(tcp://localhost:61616)?name=foo") };
        for (URI uri : compositeURIs) {
            assertTrue(uri + " must be detected as composite URI", URISupport.isCompositeURI(uri));
        }
    }

    @Test
    public void testIsCompositeURINoQueryNoSlashes() throws URISyntaxException {
        URI[] compositeURIs = new URI[] { new URI("test:(part1://host,part2://(sub1://part,sube2:part))"), new URI("test:(path)/path") };
        for (URI uri : compositeURIs) {
            assertTrue(uri + " must be detected as composite URI", URISupport.isCompositeURI(uri));
        }
    }

    @Test
    public void testIsCompositeURINoQueryNoSlashesNoParentheses() throws URISyntaxException {
        assertFalse("test:part1" + " must be detected as non-composite URI", URISupport.isCompositeURI(new URI("test:part1")));
    }

    @Test
    public void testIsCompositeURINoQueryWithSlashes() throws URISyntaxException {
        URI[] compositeURIs = new URI[] { new URI("failover://(tcp://bla:61616,tcp://bla:61617)"),
                new URI("failover://(tcp://localhost:61616,ssl://anotherhost:61617)") };
        for (URI uri : compositeURIs) {
            assertTrue(uri + " must be detected as composite URI", URISupport.isCompositeURI(uri));
        }
    }
}
