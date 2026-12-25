package fr.aoe.producer;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(OrderController.class)
class OrderControllerTest {
    @Autowired MockMvc mvc;
    @MockitoBean OrderService service;

    @Test
    void rejectsBlankCustomer() throws Exception {
        mvc.perform(post("/orders").contentType("application/json")
                .content("""
                        {"customerId":"   ","amount":10.00}
                        """)).andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    @Test
    void rejectsInvalidAmount() throws Exception {
        for (String amount : new String[]{"0", "-1", "1.001", "1000000000000", "null"}) {
            mvc.perform(post("/orders").contentType("application/json")
                    .content("{\"customerId\":\"client-1\",\"amount\":" + amount + "}"))
                    .andExpect(status().isBadRequest());
        }
        verifyNoInteractions(service);
    }
}
