use super::*;

#[test]
fn test_elements_are_nested_and_escaped() {
    let text = Xml::document("List", |xml| {
        xml.text("Size", 5);
        xml.element("Owner", |xml| xml.text("Name", "a<b>&\"c\"\r\n\u{1}é"));
    });
    let (start, rest) = text.split_once('\n').expect("two lines");
    assert_eq!(start, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
    let expected = "<List xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Size>5</Size>\
                    <Owner><Name>a&lt;b&gt;&amp;&quot;c&quot;&#xd;&#xa;&#x1;é</Name></Owner></List>";
    assert_eq!(rest, expected);
}
